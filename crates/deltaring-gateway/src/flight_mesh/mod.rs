//! Distributed Arrow Flight Mesh & Arrow Flight SQL control plane (`#[cfg(feature = "flight")]`).

pub mod flight_sql;
pub mod node;
pub mod shuffle;

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use arrow_flight::flight_service_server::FlightServiceServer;
use futures::Stream;
use tokio::net::{TcpListener, TcpStream};
use tonic::transport::Server;

pub use flight_sql::{
    decode_flight_sql_query, encode_flight_sql_query_descriptor, encode_flight_sql_ticket,
    handle_do_get, handle_get_flight_info, FlightDataStream, TICKET_SQL_PREFIX,
};
pub use node::{FlightNodeLimits, DeltaFlightNode};
pub use shuffle::{
    decode_flight_data_stream_to_batches, decode_deltaring_app_metadata, encode_deltaring_app_metadata,
    deltaring_batch_to_flight_data, deltaring_batches_to_flight_data, CreatePipelineActionRequest,
    DropPipelineActionRequest, FlightShuffleClient, FlightShuffleError, FlightStreamDecoder,
    FugueMigrateActionRequest, FugueMigrateActionResponse, HotswapPipelineActionRequest,
    PipelineActionResponse, ACTION_CREATE_PIPELINE, ACTION_DROP_PIPELINE,
    ACTION_FUGUE_MIGRATE_VNODE, ACTION_HOTSWAP_PIPELINE, TICKET_PARTITION_PREFIX,
};

/// Lightweight `futures::Stream` adapter over `tokio::net::TcpListener` (zero `tokio-stream` dep).
pub struct TcpIncoming(pub TcpListener);

impl Stream for TcpIncoming {
    type Item = Result<TcpStream, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match self.0.poll_accept(cx) {
                Poll::Ready(Ok((stream, _addr))) => {
                    let _ = stream.set_nodelay(true);
                    return Poll::Ready(Some(Ok(stream)));
                }
                Poll::Ready(Err(err))
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::ConnectionAborted
                            | std::io::ErrorKind::Interrupted
                            | std::io::ErrorKind::WouldBlock
                    ) =>
                {
                    continue;
                }
                Poll::Ready(Err(err)) => return Poll::Ready(Some(Err(err))),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// Serves a `DeltaFlightNode` on an already-bound `tokio::net::TcpListener`.
pub async fn serve_flight_mesh(
    listener: TcpListener,
    node: DeltaFlightNode,
) -> Result<(), FlightShuffleError> {
    Server::builder()
        .add_service(FlightServiceServer::new(node))
        .serve_with_incoming(TcpIncoming(listener))
        .await?;
    Ok(())
}

/// Serves a `DeltaFlightNode` with a graceful shutdown signal future.
pub async fn serve_flight_mesh_with_shutdown<F: Future<Output = ()> + Send>(
    listener: TcpListener,
    node: DeltaFlightNode,
    signal: F,
) -> Result<(), FlightShuffleError> {
    Server::builder()
        .add_service(FlightServiceServer::new(node))
        .serve_with_incoming_shutdown(TcpIncoming(listener), signal)
        .await?;
    Ok(())
}
