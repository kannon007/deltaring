//! Zero-copy Arrow Flight Shuffle framing, bounded streaming decoder, and client.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::{Action, FlightData, FlightDescriptor};
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions};
use arrow_ipc::{root_as_message, MessageHeader};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::{stream, StreamExt};
use deltaring_core::{frame_flags, CoreError, FrameEnvelope, DeltaBatch};
use deltaring_ring::VNodePartitionRouter;
use serde::{Deserialize, Serialize};
use tonic::transport::Channel;
use tonic::Status;

use deltaring_core::{decode_batch_from_aux, encode_batch_aux};
use crate::pgwire_srv::PipelineDescriptor;

pub const ACTION_CREATE_PIPELINE: &str = "create_pipeline";
pub const ACTION_DROP_PIPELINE: &str = "drop_pipeline";
pub const ACTION_HOTSWAP_PIPELINE: &str = "hotswap_pipeline";
pub const ACTION_FUGUE_MIGRATE_VNODE: &str = "fugue_migrate_vnode";
pub const TICKET_PARTITION_PREFIX: &[u8] = b"deltaring:vnode:";
const APP_META_HEADER_LEN: usize = 64 + 1 + 12;

#[derive(Debug)]
pub enum FlightShuffleError {
    Core(CoreError), Transport(tonic::transport::Error), Status(Status),
    Json(serde_json::Error), UnknownNode(u16), MalformedFrame(String),
    QuotaExceeded { requested: usize, limit: usize },
}

impl fmt::Display for FlightShuffleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Core(e) => write!(f, "flight core error: {e}"),
            Self::Transport(e) => write!(f, "flight gRPC transport error: {e}"),
            Self::Status(s) => write!(f, "flight gRPC status: {s}"),
            Self::Json(e) => write!(f, "flight JSON error: {e}"),
            Self::UnknownNode(id) => write!(f, "flight target node {id} not connected"),
            Self::MalformedFrame(m) => write!(f, "malformed flight frame: {m}"),
            Self::QuotaExceeded { requested, limit } => write!(f, "flight stream quota exceeded: {requested}B > {limit}B"),
        }
    }
}

impl std::error::Error for FlightShuffleError {}
impl From<CoreError> for FlightShuffleError { fn from(e: CoreError) -> Self { Self::Core(e) } }
impl From<tonic::transport::Error> for FlightShuffleError { fn from(e: tonic::transport::Error) -> Self { Self::Transport(e) } }
impl From<Status> for FlightShuffleError { fn from(s: Status) -> Self { Self::Status(s) } }
impl From<serde_json::Error> for FlightShuffleError { fn from(e: serde_json::Error) -> Self { Self::Json(e) } }
impl From<arrow_schema::ArrowError> for FlightShuffleError { fn from(e: arrow_schema::ArrowError) -> Self { Self::Core(CoreError::from(e)) } }

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CreatePipelineActionRequest { pub name: String, pub sql_or_spec: String }
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DropPipelineActionRequest { pub name: String }
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HotswapPipelineActionRequest { pub name: String }
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PipelineActionResponse { pub pipeline: PipelineDescriptor }
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FugueMigrateActionRequest { pub vnode_id: u16, pub source_node: u16, pub target_node: u16, pub route_epoch: u64 }
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FugueMigrateActionResponse { pub accepted: bool, pub vnode_id: u16, pub target_node: u16, pub route_epoch: u64, pub message: String }

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct PutReceipt { pub(crate) accepted_batches: u64, pub(crate) accepted_rows: u64 }

pub fn encode_deltaring_app_metadata(batch: &DeltaBatch) -> Result<Bytes, FlightShuffleError> {
    let aux = encode_batch_aux(batch);
    let z_len = u32::try_from(aux.z_bytes.len()).map_err(|_| FlightShuffleError::MalformedFrame("z_weights too large".into()))?;
    let m_len = u32::try_from(aux.mask_bytes.len()).map_err(|_| FlightShuffleError::MalformedFrame("dlq_mask too large".into()))?;
    let e_len = u32::try_from(aux.entry_bytes.len()).map_err(|_| FlightShuffleError::MalformedFrame("dlq_entries too large".into()))?;
    let mut buf = Vec::with_capacity(APP_META_HEADER_LEN + aux.z_bytes.len() + aux.mask_bytes.len() + aux.entry_bytes.len());
    buf.extend_from_slice(&batch.envelope.to_le_bytes());
    buf.push(aux.flags_u8);
    buf.extend_from_slice(&z_len.to_le_bytes());
    buf.extend_from_slice(&m_len.to_le_bytes());
    buf.extend_from_slice(&e_len.to_le_bytes());
    buf.extend_from_slice(&aux.z_bytes);
    buf.extend_from_slice(&aux.mask_bytes);
    buf.extend_from_slice(&aux.entry_bytes);
    Ok(Bytes::from(buf))
}

pub fn decode_deltaring_app_metadata(meta: &[u8], payload: RecordBatch) -> Result<DeltaBatch, FlightShuffleError> {
    if meta.len() < APP_META_HEADER_LEN {
        return Err(FlightShuffleError::MalformedFrame("app_metadata shorter than 77B".into()));
    }
    let env = FrameEnvelope::try_from_le_bytes(&meta[0..64].try_into().expect("64B"))?;
    let flags_u8 = meta[64];
    let z_len = u32::from_le_bytes(meta[65..69].try_into().expect("4B")) as usize;
    let m_len = u32::from_le_bytes(meta[69..73].try_into().expect("4B")) as usize;
    let e_len = u32::from_le_bytes(meta[73..77].try_into().expect("4B")) as usize;
    let expected = APP_META_HEADER_LEN.checked_add(z_len).and_then(|n| n.checked_add(m_len))
        .and_then(|n| n.checked_add(e_len))
        .ok_or_else(|| FlightShuffleError::MalformedFrame("app_metadata length overflow".into()))?;
    if expected != meta.len() {
        return Err(FlightShuffleError::MalformedFrame("app_metadata length mismatch".into()));
    }
    let (z_s, rest) = meta[APP_META_HEADER_LEN..].split_at(z_len);
    let (m_s, e_s) = rest.split_at(m_len);
    Ok(decode_batch_from_aux(env, flags_u8, z_s, m_s, e_s, payload)?)
}

fn fd_from_encoded(ed: arrow_ipc::writer::EncodedData, descriptor: Option<FlightDescriptor>, app_metadata: Bytes) -> FlightData {
    FlightData { flight_descriptor: descriptor, data_header: Bytes::from(ed.ipc_message), app_metadata, data_body: Bytes::from(ed.arrow_data) }
}

pub fn deltaring_batch_to_flight_data(batch: &DeltaBatch, descriptor: Option<FlightDescriptor>) -> Result<Vec<FlightData>, FlightShuffleError> {
    let gen = IpcDataGenerator::default();
    let opts = IpcWriteOptions::default();
    let mut dict_tracker = DictionaryTracker::new(false);
    let mut comp_ctx = IpcWriteContext::default();
    let schema_ed = gen.schema_to_bytes_with_dictionary_tracker(batch.payload.schema().as_ref(), &mut dict_tracker, &opts);
    let (dict_eds, rb_ed) = gen.encode(&batch.payload, &mut dict_tracker, &opts, &mut comp_ctx)?;
    let app_meta = encode_deltaring_app_metadata(batch)?;
    let mut out = Vec::with_capacity(2 + dict_eds.len());
    out.push(fd_from_encoded(schema_ed, descriptor, Bytes::new()));
    for d in dict_eds { out.push(fd_from_encoded(d, None, Bytes::new())); }
    out.push(fd_from_encoded(rb_ed, None, app_meta));
    Ok(out)
}

/// Encodes multiple `DeltaBatch`es into a single Arrow Flight stream, emitting
/// `MessageHeader::Schema` once at stream start and re-emitting + resetting
/// `DictionaryTracker` only when the batch schema changes.
pub fn deltaring_batches_to_flight_data(batches: &[DeltaBatch]) -> Result<Vec<FlightData>, FlightShuffleError> {
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let gen = IpcDataGenerator::default();
    let opts = IpcWriteOptions::default();
    let mut dict_tracker = DictionaryTracker::new(false);
    let mut comp_ctx = IpcWriteContext::default();
    let mut active_schema: Option<SchemaRef> = None;
    let mut out = Vec::with_capacity(batches.len().saturating_add(1));
    for batch in batches {
        let schema = batch.payload.schema();
        if active_schema.as_ref().is_none_or(|cur| cur.as_ref() != schema.as_ref()) {
            dict_tracker = DictionaryTracker::new(false);
            let schema_ed = gen.schema_to_bytes_with_dictionary_tracker(schema.as_ref(), &mut dict_tracker, &opts);
            out.push(fd_from_encoded(schema_ed, None, Bytes::new()));
            active_schema = Some(schema);
        }
        let (dict_eds, rb_ed) = gen.encode(&batch.payload, &mut dict_tracker, &opts, &mut comp_ctx)?;
        let app_meta = encode_deltaring_app_metadata(batch)?;
        for d in dict_eds { out.push(fd_from_encoded(d, None, Bytes::new())); }
        out.push(fd_from_encoded(rb_ed, None, app_meta));
    }
    Ok(out)
}

/// Incremental, byte-bounded decoder turning a stream of `FlightData` into `DeltaBatch`es.
pub struct FlightStreamDecoder {
    active_schema: Option<SchemaRef>,
    dicts: HashMap<i64, ArrayRef>,
    bytes_seen: usize,
    max_bytes: usize,
}

impl FlightStreamDecoder {
    pub fn new(max_bytes: usize) -> Self {
        Self { active_schema: None, dicts: HashMap::new(), bytes_seen: 0, max_bytes }
    }

    pub fn bytes_seen(&self) -> usize { self.bytes_seen }

    pub fn push_frame(&mut self, fd: FlightData) -> Result<Option<DeltaBatch>, FlightShuffleError> {
        let frame_bytes = fd.data_header.len().saturating_add(fd.data_body.len()).saturating_add(fd.app_metadata.len());
        let requested = self.bytes_seen.saturating_add(frame_bytes);
        if requested > self.max_bytes {
            return Err(FlightShuffleError::QuotaExceeded { requested, limit: self.max_bytes });
        }
        self.bytes_seen = requested;
        let msg = root_as_message(&fd.data_header)
            .map_err(|e| FlightShuffleError::MalformedFrame(format!("invalid IPC header: {e}")))?;
        match msg.header_type() {
            MessageHeader::Schema => {
                let fb = msg.header_as_schema().ok_or_else(|| FlightShuffleError::MalformedFrame("missing IPC schema".into()))?;
                let schema = arrow_ipc::convert::try_fb_to_schema(fb)
                    .map_err(|e| FlightShuffleError::MalformedFrame(format!("invalid IPC schema: {e}")))?;
                self.active_schema = Some(Arc::new(schema));
                self.dicts.clear();
                Ok(None)
            }
            MessageHeader::DictionaryBatch => {
                let schema = self.active_schema.as_ref().ok_or_else(|| FlightShuffleError::MalformedFrame("DictionaryBatch before Schema".into()))?;
                let fb = msg.header_as_dictionary_batch().ok_or_else(|| FlightShuffleError::MalformedFrame("missing DictionaryBatch".into()))?;
                arrow_ipc::reader::read_dictionary(&Buffer::from_slice_ref(&fd.data_body), fb, schema, &mut self.dicts, &msg.version())?;
                Ok(None)
            }
            MessageHeader::RecordBatch => {
                let schema = self.active_schema.as_ref().ok_or_else(|| FlightShuffleError::MalformedFrame("RecordBatch before Schema".into()))?;
                let fb = msg.header_as_record_batch().ok_or_else(|| FlightShuffleError::MalformedFrame("missing RecordBatch".into()))?;
                let rb = arrow_ipc::reader::read_record_batch(
                    &Buffer::from_slice_ref(&fd.data_body), fb, Arc::clone(schema), &self.dicts, None, &msg.version(),
                )?;
                Ok(Some(decode_deltaring_app_metadata(&fd.app_metadata, rb)?))
            }
            other => Err(FlightShuffleError::MalformedFrame(format!("unsupported IPC header {other:?}"))),
        }
    }
}

pub fn decode_flight_data_stream_to_batches(frames: Vec<FlightData>) -> Result<Vec<DeltaBatch>, FlightShuffleError> {
    let mut decoder = FlightStreamDecoder::new(usize::MAX);
    let mut out = Vec::new();
    for fd in frames {
        if let Some(batch) = decoder.push_frame(fd)? { out.push(batch); }
    }
    Ok(out)
}

pub struct FlightShuffleClient { clients: BTreeMap<u16, FlightServiceClient<Channel>> }

impl FlightShuffleClient {
    pub async fn connect(endpoints: BTreeMap<u16, String>) -> Result<Self, FlightShuffleError> {
        let mut clients = BTreeMap::new();
        for (node_id, uri) in endpoints {
            let channel = Channel::from_shared(uri)
                .map_err(|e| FlightShuffleError::MalformedFrame(format!("invalid URI: {e}")))?
                .connect().await?;
            clients.insert(node_id, FlightServiceClient::new(channel));
        }
        Ok(Self { clients })
    }

    pub async fn send_batch_to_node(&mut self, node_id: u16, batch: &DeltaBatch) -> Result<u64, FlightShuffleError> {
        let client = self.clients.get_mut(&node_id).ok_or(FlightShuffleError::UnknownNode(node_id))?;
        let frames = deltaring_batch_to_flight_data(batch, None)?;
        let mut resp = client.do_put(stream::iter(frames)).await?.into_inner();
        let mut accepted_batches = 0u64;
        let mut accepted_rows = 0u64;
        while let Some(ack) = resp.next().await {
            let r: PutReceipt = serde_json::from_slice(&ack?.app_metadata)?;
            accepted_batches = accepted_batches.saturating_add(r.accepted_batches);
            accepted_rows = accepted_rows.saturating_add(r.accepted_rows);
        }
        let expected_rows = batch.num_rows() as u64;
        if accepted_batches != 1 || accepted_rows != expected_rows {
            return Err(FlightShuffleError::MalformedFrame(format!(
                "put receipt mismatch: accepted ({accepted_batches} batches, {accepted_rows} rows), expected (1, {expected_rows})"
            )));
        }
        Ok(accepted_rows)
    }

    pub async fn shuffle_batch(&mut self, router: &VNodePartitionRouter, batch: &DeltaBatch) -> Result<Vec<u16>, FlightShuffleError> {
        if (batch.envelope.flags & frame_flags::BROADCAST_VNODE) != 0 {
            let mut router_nodes = BTreeSet::new();
            for vid in 0..=u16::MAX {
                router_nodes.insert(router.node_of(vid));
            }
            for &node_id in &router_nodes {
                if !self.clients.contains_key(&node_id) {
                    return Err(FlightShuffleError::UnknownNode(node_id));
                }
            }
            let targets: Vec<u16> = self.clients.keys().copied().collect();
            for node_id in &targets { self.send_batch_to_node(*node_id, batch).await?; }
            return Ok(targets);
        }
        let target = router.node_of(batch.envelope.vnode_id);
        self.send_batch_to_node(target, batch).await?;
        Ok(vec![target])
    }

    pub async fn do_action(&mut self, node_id: u16, action_type: &str, body: Vec<u8>) -> Result<Vec<Vec<u8>>, FlightShuffleError> {
        let client = self.clients.get_mut(&node_id).ok_or(FlightShuffleError::UnknownNode(node_id))?;
        let mut stream = client.do_action(Action { r#type: action_type.to_owned(), body: Bytes::from(body) }).await?.into_inner();
        let mut out = Vec::new();
        while let Some(item) = stream.next().await { out.push(item?.body.to_vec()); }
        Ok(out)
    }
}
