mod alerts;
mod api;
mod audit;
mod auth;
mod cli;
mod config;
mod error;
mod filter;
mod guard;
mod ldap;
mod masking;
mod mcp;
mod metrics;
mod msgindex;
mod oauth;
mod odd;
mod oidc;
mod rbac;
mod registry;
mod scrape;
mod state;
mod stats;
mod web;

use axum::Router;
use clap::Parser;
use tower_http::trace::TraceLayer;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    ottla_serde::limit_avro();
    // Dependencies enable two providers, and rustls panics rather than pick one. This one offers X25519MLKEM768 first.
    rustls::crypto::aws_lc_rs::default_provider().install_default().expect("the only TLS provider installed");
    match cli::Cli::parse().command {
        None | Some(cli::Command::Serve) => {}
        Some(cli::Command::SqlWorker) => return api::sql::worker(),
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
    let (listen, base) = (cfg.listen.clone(), cfg.base_path.clone());
    let state = state::Shared::new(state::AppState::new(cfg)?);
    stats::spawn(state.clone());
    odd::spawn(state.clone());
    msgindex::spawn(state.clone());

    let app = Router::new()
        .nest("/api", api::router())
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route("/metrics", axum::routing::get(metrics::get))
        .route("/mcp", axum::routing::post(mcp::post).get(mcp::get))
        .route("/.well-known/oauth-protected-resource", axum::routing::get(oauth::metadata))
        .route("/.well-known/oauth-protected-resource/mcp", axum::routing::get(oauth::metadata))
        .fallback(web::serve);
    // Under a base path the whole server moves there; the root only points at it, and answers health checks.
    let app = match base {
        Some(base) => {
            let home = format!("{base}/");
            Router::new()
                .nest(&base, app)
                .route(&home, axum::routing::get(web::serve))
                .route("/healthz", axum::routing::get(|| async { "ok" }))
                .route("/", axum::routing::get(move || async move { axum::response::Redirect::temporary(&home) }))
        }
        None => app,
    };
    let app = app.layer(axum::middleware::from_fn_with_state(state.clone(), guard::guard)).layer(TraceLayer::new_for_http()).with_state(state);

    let listener = tokio::net::TcpListener::bind(&listen).await?;
    tracing::info!("listening on http://{listen}");
    axum::serve(listener, app.into_make_service_with_connect_info::<std::net::SocketAddr>()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    /// The order comes from a feature of rustls, which an update of the dependencies could drop.
    #[test]
    fn tls_offers_a_post_quantum_exchange_first() {
        assert_eq!(rustls::crypto::aws_lc_rs::default_provider().kx_groups[0].name(), rustls::NamedGroup::X25519MLKEM768);
    }
}
