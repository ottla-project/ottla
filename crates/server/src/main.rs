mod api;
mod audit;
mod cli;
mod auth;
mod config;
mod error;
mod filter;
mod ldap;
mod masking;
mod mcp;
mod metrics;
mod oidc;
mod push;
mod rbac;
mod scrape;
mod registry;
mod state;
mod stats;
mod web;

use std::sync::Arc;

use axum::Router;
use clap::Parser;
use tower_http::trace::TraceLayer;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    match cli::Cli::parse().command {
        None | Some(cli::Command::Serve) => {}
        Some(cli::Command::HashPassword) => {
            let mut line = String::new();
            std::io::stdin().read_line(&mut line)?;
            println!("{}", auth::hash_password(line.trim_end_matches(['\n', '\r']))?);
            return Ok(());
        }
        Some(cli::Command::NewToken) => {
            let (token, hash) = auth::new_api_token()?;
            println!("token: {token}\nhash:  {hash}\n\nThe token is shown once. Put the hash under [[auth.tokens]] in ottla.toml.");
            return Ok(());
        }
        Some(cli::Command::Openapi) => {
            println!("{}", serde_json::to_string_pretty(&api::openapi::document())?);
            return Ok(());
        }
        Some(command) => return cli::run(command).await,
    }

    tracing_subscriber::fmt::init();
    let cfg = config::Config::load()?;
    let listen = cfg.listen.clone();
    let state = Arc::new(state::AppState::new(cfg)?);
    audit::spawn(state.clone());
    stats::spawn(state.clone());
    push::spawn(state.clone());

    let app = Router::new()
        .nest("/api", api::router())
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route("/metrics", axum::routing::get(metrics::get))
        .route("/mcp", axum::routing::post(mcp::post).get(mcp::get))
        .fallback(web::serve)
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&listen).await?;
    tracing::info!("listening on http://{listen}");
    axum::serve(listener, app).await?;
    Ok(())
}
