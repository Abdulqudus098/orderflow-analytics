use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use tokio::sync::{broadcast, RwLock};
use tower_http::cors::CorsLayer;
use tower_http::services::ServeDir;
use tracing::info;

use crate::types::DashboardPayload;

#[derive(Clone)]
pub struct AppState {
    pub tx: broadcast::Sender<String>,
    pub latest: Arc<RwLock<Option<DashboardPayload>>>,
}

pub async fn run_server(port: u16, web_dir: PathBuf, state: AppState) -> anyhow::Result<()> {
    let app = Router::new()
        .route("/ws", get(ws_handler))
        .route("/api/latest", get(latest_handler))
        .nest_service("/", ServeDir::new(web_dir))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    info!("Live dashboard available at http://{addr}");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn latest_handler(State(state): State<AppState>) -> impl IntoResponse {
    let guard = state.latest.read().await;
    Json(guard.clone())
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

async fn handle_socket(mut socket: WebSocket, state: AppState) {
    // Send latest snapshot immediately on connect
    if let Some(latest) = state.latest.read().await.clone() {
        if let Ok(json) = serde_json::to_string(&latest) {
            let _ = socket.send(Message::Text(json)).await;
        }
    }

    let mut rx = state.tx.subscribe();
    while let Ok(payload) = rx.recv().await {
        if socket.send(Message::Text(payload)).await.is_err() {
            break;
        }
    }
}
