mod api;
mod auth;
mod config;
mod error;
mod filter;
mod masking;
mod rbac;
mod registry;
mod state;
mod web;

use std::sync::Arc;

use axum::Router;
use tower_http::trace::TraceLayer;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if std::env::args().nth(1).as_deref() == Some("hash-password") {
        let mut line = String::new();
        std::io::stdin().read_line(&mut line)?;
        println!("{}", auth::hash_password(line.trim_end_matches(['\n', '\r']))?);
        return Ok(());
    }

    tracing_subscriber::fmt::init();
    let cfg = config::Config::load()?;
    let listen = cfg.listen.clone();
    let state = Arc::new(state::AppState::new(cfg)?);

    let app = Router::new()
        .nest("/api", api::router())
        .fallback(web::serve)
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&listen).await?;
    tracing::info!("listening on http://{listen}");
    axum::serve(listener, app).await?;
    Ok(())
}
