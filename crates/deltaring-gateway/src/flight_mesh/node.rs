//! Single-copy, quota-bounded `DeltaFlightNode` gRPC service.

use std::collections::{BTreeMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use arrow_flight::flight_service_server::FlightService;
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use bytes::Bytes;
use futures::{stream, Stream, StreamExt};
use deltaring_core::DeltaBatch;
use tokio::sync::Notify;
use tonic::{Request, Response, Status, Streaming};

use crate::pgwire_srv::ControlPlaneCatalog;

use super::flight_sql::{catalog_err_to_status, handle_do_get, handle_get_flight_info};
use super::shuffle::{
    deltaring_batches_to_flight_data, CreatePipelineActionRequest, DropPipelineActionRequest,
    FlightShuffleError, FlightStreamDecoder, FugueMigrateActionRequest, FugueMigrateActionResponse,
    HotswapPipelineActionRequest, PipelineActionResponse, PutReceipt, ACTION_CREATE_PIPELINE,
    ACTION_DROP_PIPELINE, ACTION_FUGUE_MIGRATE_VNODE, ACTION_HOTSWAP_PIPELINE,
    TICKET_PARTITION_PREFIX,
};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct FlightNodeLimits {
    pub max_do_put_bytes: usize,
    pub max_buffered_bytes: usize,
    pub max_buffered_batches: usize,
    pub max_migration_requests: usize,
}

impl Default for FlightNodeLimits {
    fn default() -> Self {
        Self {
            max_do_put_bytes: 64 * 1024 * 1024,
            max_buffered_bytes: 256 * 1024 * 1024,
            max_buffered_batches: 16_384,
            max_migration_requests: 1_024,
        }
    }
}

struct NodeState {
    next_seq: u64,
    buffered_bytes: usize,
    buffered_batches: usize,
    partitions: BTreeMap<u16, VecDeque<(u64, usize, DeltaBatch)>>,
    migration_requests: VecDeque<FugueMigrateActionRequest>,
}

#[derive(Clone)]
pub struct DeltaFlightNode {
    node_id: u16,
    catalog: ControlPlaneCatalog,
    limits: FlightNodeLimits,
    state: Arc<Mutex<NodeState>>,
    inbox_notify: Arc<Notify>,
}

impl DeltaFlightNode {
    pub fn new(node_id: u16, catalog: ControlPlaneCatalog) -> Self {
        Self::with_limits(node_id, catalog, FlightNodeLimits::default())
    }

    pub fn with_limits(node_id: u16, catalog: ControlPlaneCatalog, limits: FlightNodeLimits) -> Self {
        let state = NodeState {
            next_seq: 0, buffered_bytes: 0, buffered_batches: 0,
            partitions: BTreeMap::new(), migration_requests: VecDeque::new(),
        };
        Self { node_id, catalog, limits, state: Arc::new(Mutex::new(state)), inbox_notify: Arc::new(Notify::new()) }
    }

    pub fn node_id(&self) -> u16 { self.node_id }
    pub fn catalog(&self) -> &ControlPlaneCatalog { &self.catalog }
    pub fn limits(&self) -> FlightNodeLimits { self.limits }
    pub fn inbox_notify(&self) -> Arc<Notify> { Arc::clone(&self.inbox_notify) }
    pub fn buffered_bytes(&self) -> usize { self.state.lock().unwrap_or_else(|e| e.into_inner()).buffered_bytes }
    pub fn buffered_batches(&self) -> usize { self.state.lock().unwrap_or_else(|e| e.into_inner()).buffered_batches }

    pub fn drain_inbox(&self) -> Vec<DeltaBatch> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut ordered = Vec::with_capacity(st.buffered_batches);
        for (_, mut q) in std::mem::take(&mut st.partitions) {
            while let Some((seq, _, batch)) = q.pop_front() { ordered.push((seq, batch)); }
        }
        st.buffered_bytes = 0;
        st.buffered_batches = 0;
        drop(st);
        ordered.sort_by_key(|(seq, _)| *seq);
        ordered.into_iter().map(|(_, b)| b).collect()
    }

    pub fn migration_requests(&self) -> Vec<FugueMigrateActionRequest> {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).migration_requests.iter().cloned().collect()
    }

    pub fn drain_migration_requests(&self) -> Vec<FugueMigrateActionRequest> {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).migration_requests.drain(..).collect()
    }
}

fn batch_footprint_bytes(batch: &DeltaBatch) -> usize {
    let payload = batch.payload.get_array_memory_size();
    let z = batch.z_weights.as_ref().map_or(0, |w| w.len().saturating_mul(4));
    let m = batch.dlq_mask.as_ref().map_or(0, |b| b.len().div_ceil(8));
    let dlq = batch.dlq_entries.len().saturating_mul(std::mem::size_of::<deltaring_core::DlqEntry>());
    64usize.saturating_add(payload).saturating_add(z).saturating_add(m).saturating_add(dlq)
}

fn parse_vnode_ticket(rest: &[u8]) -> Result<u16, Status> {
    std::str::from_utf8(rest).map_err(|_| Status::invalid_argument("non-UTF8 vnode ticket"))?
        .trim().parse::<u16>().map_err(|_| Status::invalid_argument("invalid vnode_id in ticket"))
}

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl FlightService for DeltaFlightNode {
    type HandshakeStream = BoxStream<HandshakeResponse>;
    type ListFlightsStream = BoxStream<FlightInfo>;
    type DoGetStream = BoxStream<FlightData>;
    type DoPutStream = BoxStream<PutResult>;
    type DoActionStream = BoxStream<arrow_flight::Result>;
    type ListActionsStream = BoxStream<ActionType>;
    type DoExchangeStream = BoxStream<FlightData>;

    async fn handshake(&self, _: Request<Streaming<HandshakeRequest>>) -> Result<Response<Self::HandshakeStream>, Status> { Err(Status::unimplemented("handshake")) }
    async fn list_flights(&self, _: Request<Criteria>) -> Result<Response<Self::ListFlightsStream>, Status> { Err(Status::unimplemented("list_flights")) }
    async fn get_schema(&self, _: Request<FlightDescriptor>) -> Result<Response<SchemaResult>, Status> { Err(Status::unimplemented("get_schema")) }
    async fn poll_flight_info(&self, _: Request<FlightDescriptor>) -> Result<Response<PollInfo>, Status> { Err(Status::unimplemented("poll_flight_info")) }
    async fn do_exchange(&self, _: Request<Streaming<FlightData>>) -> Result<Response<Self::DoExchangeStream>, Status> { Err(Status::unimplemented("do_exchange")) }

    async fn get_flight_info(&self, request: Request<FlightDescriptor>) -> Result<Response<FlightInfo>, Status> {
        let desc = request.into_inner();
        if let Some(rest) = desc.cmd.strip_prefix(TICKET_PARTITION_PREFIX) {
            let vid = parse_vnode_ticket(rest)?;
            let schema = {
                let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                st.partitions.get(&vid).and_then(|q| q.front()).map(|(_, _, b)| b.payload.schema())
                    .ok_or_else(|| Status::not_found(format!("no buffered batches for vnode {vid}")))?
            };
            let ticket = Ticket::new(desc.cmd.clone());
            let info = FlightInfo::new().try_with_schema(schema.as_ref()).map_err(|e| Status::internal(e.to_string()))?
                .with_descriptor(desc).with_endpoint(FlightEndpoint::new().with_ticket(ticket));
            return Ok(Response::new(info));
        }
        Ok(Response::new(handle_get_flight_info(&self.catalog, desc)?))
    }

    async fn do_get(&self, request: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        let ticket = request.into_inner();
        if let Some(rest) = ticket.ticket.strip_prefix(TICKET_PARTITION_PREFIX) {
            let vid = parse_vnode_ticket(rest)?;
            let removed = {
                let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                let Some(q) = st.partitions.remove(&vid).filter(|q| !q.is_empty()) else {
                    return Err(Status::not_found(format!("no buffered batches for vnode {vid}")));
                };
                let bytes = q.iter().fold(0usize, |a, (_, sz, _)| a.saturating_add(*sz));
                st.buffered_bytes = st.buffered_bytes.saturating_sub(bytes);
                st.buffered_batches = st.buffered_batches.saturating_sub(q.len());
                q
            };
            let batches: Vec<DeltaBatch> = removed.into_iter().map(|(_, _, b)| b).collect();
            let frames = deltaring_batches_to_flight_data(&batches).map_err(|e| Status::internal(e.to_string()))?;
            return Ok(Response::new(Box::pin(stream::iter(frames.into_iter().map(Ok)))));
        }
        Ok(Response::new(handle_do_get(&self.catalog, ticket)?))
    }

    async fn do_put(&self, request: Request<Streaming<FlightData>>) -> Result<Response<Self::DoPutStream>, Status> {
        let mut inbound = request.into_inner();
        let mut decoder = FlightStreamDecoder::new(self.limits.max_do_put_bytes);
        let mut sized: Vec<(usize, DeltaBatch)> = Vec::new();
        let mut call_bytes = 0usize;
        while let Some(item) = inbound.next().await {
            match decoder.push_frame(item?) {
                Ok(Some(b)) => {
                    let sz = batch_footprint_bytes(&b);
                    let next_bytes = call_bytes.saturating_add(sz);
                    let next_batches = sized.len().saturating_add(1);
                    {
                        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        if st.buffered_bytes.saturating_add(next_bytes) > self.limits.max_buffered_bytes
                            || st.buffered_batches.saturating_add(next_batches) > self.limits.max_buffered_batches
                        {
                            return Err(Status::resource_exhausted("flight node buffer quota exceeded"));
                        }
                    }
                    call_bytes = next_bytes;
                    sized.push((sz, b));
                }
                Ok(None) => {}
                Err(FlightShuffleError::QuotaExceeded { requested, limit }) => {
                    return Err(Status::resource_exhausted(format!("do_put stream {requested}B exceeds limit {limit}B")));
                }
                Err(e) => return Err(Status::invalid_argument(e.to_string())),
            }
        }
        let accepted_batches = sized.len() as u64;
        let accepted_rows: u64 = sized.iter().map(|(_, b)| b.num_rows() as u64).sum();
        {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.buffered_bytes.saturating_add(call_bytes) > self.limits.max_buffered_bytes
                || st.buffered_batches.saturating_add(sized.len()) > self.limits.max_buffered_batches
            {
                return Err(Status::resource_exhausted("flight node buffer quota exceeded"));
            }
            for (sz, b) in sized {
                let (vid, seq) = (b.envelope.vnode_id, st.next_seq);
                st.next_seq = st.next_seq.saturating_add(1);
                st.partitions.entry(vid).or_default().push_back((seq, sz, b));
                st.buffered_bytes = st.buffered_bytes.saturating_add(sz);
                st.buffered_batches = st.buffered_batches.saturating_add(1);
            }
        }
        self.inbox_notify.notify_waiters();
        let receipt = serde_json::to_vec(&PutReceipt { accepted_batches, accepted_rows }).map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(Box::pin(stream::iter(vec![Ok(PutResult { app_metadata: Bytes::from(receipt) })]))))
    }

    async fn do_action(&self, request: Request<Action>) -> Result<Response<Self::DoActionStream>, Status> {
        let action = request.into_inner();
        let payload = match action.r#type.as_str() {
            ACTION_CREATE_PIPELINE => {
                let req: CreatePipelineActionRequest = serde_json::from_slice(&action.body).map_err(|e| Status::invalid_argument(e.to_string()))?;
                let pipeline = self.catalog.create_pipeline(req.name, req.sql_or_spec).map_err(catalog_err_to_status)?;
                serde_json::to_vec(&PipelineActionResponse { pipeline }).map_err(|e| Status::internal(e.to_string()))?
            }
            ACTION_DROP_PIPELINE => {
                let req: DropPipelineActionRequest = serde_json::from_slice(&action.body).map_err(|e| Status::invalid_argument(e.to_string()))?;
                let pipeline = self.catalog.drop_pipeline(&req.name, false).map_err(catalog_err_to_status)?.ok_or_else(|| Status::not_found(req.name))?;
                serde_json::to_vec(&PipelineActionResponse { pipeline }).map_err(|e| Status::internal(e.to_string()))?
            }
            ACTION_HOTSWAP_PIPELINE => {
                let req: HotswapPipelineActionRequest = serde_json::from_slice(&action.body).map_err(|e| Status::invalid_argument(e.to_string()))?;
                let pipeline = self.catalog.hotswap_pipeline(&req.name).map_err(catalog_err_to_status)?;
                serde_json::to_vec(&PipelineActionResponse { pipeline }).map_err(|e| Status::internal(e.to_string()))?
            }
            ACTION_FUGUE_MIGRATE_VNODE => {
                let req: FugueMigrateActionRequest = serde_json::from_slice(&action.body).map_err(|e| Status::invalid_argument(e.to_string()))?;
                {
                    let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.migration_requests.len() >= self.limits.max_migration_requests {
                        return Err(Status::resource_exhausted("migration request queue limit exceeded"));
                    }
                    st.migration_requests.push_back(req.clone());
                }
                let resp = FugueMigrateActionResponse {
                    accepted: true, vnode_id: req.vnode_id, target_node: req.target_node, route_epoch: req.route_epoch,
                    message: format!("node {} accepted Fugue migration for vnode {}", self.node_id, req.vnode_id),
                };
                serde_json::to_vec(&resp).map_err(|e| Status::internal(e.to_string()))?
            }
            other => return Err(Status::unimplemented(format!("unknown action {other}"))),
        };
        Ok(Response::new(Box::pin(stream::iter(vec![Ok(arrow_flight::Result { body: Bytes::from(payload) })]))))
    }

    async fn list_actions(&self, _: Request<Empty>) -> Result<Response<Self::ListActionsStream>, Status> {
        let actions = [
            (ACTION_CREATE_PIPELINE, "Create pipeline"), (ACTION_DROP_PIPELINE, "Drop pipeline"),
            (ACTION_HOTSWAP_PIPELINE, "Hotswap pipeline Wasm"), (ACTION_FUGUE_MIGRATE_VNODE, "Trigger Fugue VNode migration"),
        ].into_iter().map(|(t, d)| Ok(ActionType { r#type: t.into(), description: d.into() })).collect::<Vec<_>>();
        Ok(Response::new(Box::pin(stream::iter(actions))))
    }
}
