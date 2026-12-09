use crate::{
    anthropic::{Content, Event, Failure, Frames, Request},
    config::{AnyError, Config},
    pool::{Pool, Segment},
};
use axum::{
    extract::{rejection::JsonRejection, DefaultBodyLimit, Query, Request as HttpRequest, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{
        sse::{Event as SseEvent, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{convert::Infallible, future::IntoFuture, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    signal,
    sync::{mpsc, oneshot},
    time,
};
use tokio_stream::wrappers::ReceiverStream;

#[derive(Clone)]
struct App {
    pool: Arc<Pool>,
    api_key: Option<Arc<str>>,
}

pub async fn serve(config: Config) -> Result<(), AnyError> {
    if !config.listen.ip().is_loopback() && config.api_key.is_none() {
        return Err("an API key is required to listen on a non-loopback address".into());
    }
    let listener = TcpListener::bind(config.listen).await?;
    let mut terminate = signal::unix::signal(signal::unix::SignalKind::terminate())?;
    let interrupt = async {
        tokio::select! {
            result = signal::ctrl_c() => { result?; }
            _ = terminate.recv() => {}
        }
        Ok::<(), std::io::Error>(())
    };
    tokio::pin!(interrupt);
    let prewarm = config.prewarm;
    let api_key = config.api_key.as_deref().map(Arc::from);
    let pool = Pool::new(config).await?;
    if prewarm {
        let prewarmed = tokio::select! {
            result = pool.prewarm() => result,
            result = &mut interrupt => {
                pool.shutdown().await;
                return Ok(result?);
            }
        };
        if let Err(error) = prewarmed {
            pool.shutdown().await;
            return Err(error.message.into());
        }
    }
    let app = router(App {
        pool: pool.clone(),
        api_key,
    });
    let (close, closing) = oneshot::channel();
    tracing::info!(listen = %listener.local_addr()?, "gateway listening");
    let serving = axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = closing.await;
        })
        .into_future();
    tokio::pin!(serving);
    tokio::select! {
        result = &mut serving => {
            pool.shutdown().await;
            Ok(result?)
        }
        result = &mut interrupt => {
            let _ = close.send(());
            pool.shutdown().await;
            if let Ok(served) = time::timeout(Duration::from_secs(5), &mut serving).await {
                served?;
            }
            Ok(result?)
        }
    }
}

fn router(app: App) -> Router {
    Router::new()
        .route("/v1/models", get(models))
        .route("/v1/messages", post(messages))
        .route("/v1/messages/count_tokens", post(count_tokens))
        .route_layer(middleware::from_fn_with_state(
            app.api_key.clone(),
            authorize,
        ))
        .route("/healthz", get(health))
        .layer(DefaultBodyLimit::max(12 * 1024 * 1024))
        .with_state(app)
}

async fn health(State(app): State<App>) -> Json<Value> {
    Json(app.pool.health().await)
}

#[derive(Deserialize)]
struct ModelQuery {
    #[serde(default)]
    refresh: bool,
}

async fn models(
    State(app): State<App>,
    query: Result<Query<ModelQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Json<Value>, Failure> {
    let Query(query) = query.map_err(|_| Failure::invalid("invalid model query"))?;
    let models = app.pool.models(query.refresh).await?;
    let models: Vec<_> = models
        .iter()
        .map(|model| {
            json!({
                "id":model.model_id,"type":"model","display_name":model.name,
                "created_at":"1970-01-01T00:00:00Z","object":"model","created":0,"owned_by":"google"
            })
        })
        .collect();
    Ok(Json(
        json!({"object":"list","first_id":models.first().map(|model| &model["id"]),
        "last_id":models.last().map(|model| &model["id"]),"has_more":false,"data":models}),
    ))
}

async fn count_tokens(body: Result<Json<Request>, JsonRejection>) -> Result<Json<Value>, Failure> {
    let request = parse(body)?;
    request.validate(false)?;
    Ok(Json(json!({"input_tokens":request.input_tokens()})))
}

async fn messages(
    State(app): State<App>,
    headers: HeaderMap,
    body: Result<Json<Request>, JsonRejection>,
) -> Result<Response, Failure> {
    let request = parse(body)?;
    request.validate(true)?;
    let stream = request.stream;
    let effort = headers
        .get("x-magpie-effort")
        .and_then(|value| value.to_str().ok());
    let segment = app.pool.begin(request, effort).await?;
    if stream {
        stream_response(segment).await
    } else {
        message_response(segment).await
    }
}

fn parse(body: Result<Json<Request>, JsonRejection>) -> Result<Request, Failure> {
    match body {
        Ok(Json(request)) => Ok(request),
        Err(error) if error.status() == StatusCode::PAYLOAD_TOO_LARGE => Err(Failure::new(
            413,
            "request_too_large",
            "request body exceeds gateway limit",
        )),
        Err(error) => Err(Failure::invalid(error.body_text())),
    }
}

async fn authorize(
    State(key): State<Option<Arc<str>>>,
    request: HttpRequest,
    next: Next,
) -> Result<Response, Failure> {
    let Some(key) = key.as_deref() else {
        return Ok(next.run(request).await);
    };
    let headers = request.headers();
    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, key)| key);
    let api_key = headers
        .get("x-api-key")
        .and_then(|value| value.to_str().ok());
    if [authorization, api_key]
        .into_iter()
        .flatten()
        .any(|candidate| same_key(candidate.as_bytes(), key.as_bytes()))
    {
        Ok(next.run(request).await)
    } else {
        Err(Failure::new(
            401,
            "authentication_error",
            "missing or invalid API key",
        ))
    }
}

fn same_key(given: &[u8], expected: &[u8]) -> bool {
    if given.len() != expected.len() {
        return false;
    }
    given
        .iter()
        .zip(expected)
        .fold(0, |difference, (left, right)| difference | (left ^ right))
        == 0
}

async fn message_response(mut segment: Segment) -> Result<Response, Failure> {
    let mut content = Content::default();
    while let Some(event) = segment.events.recv().await {
        match event {
            Event::Piece(piece) => content.push(piece),
            Event::Finish(stop, usage) => {
                return Ok(
                    Json(segment.meta.value(content.blocks(), Some(stop), usage)).into_response(),
                )
            }
            Event::Fail(error) => return Err(error),
        }
    }
    Err(Failure::api("ACP turn ended without a result"))
}

async fn stream_response(mut segment: Segment) -> Result<Response, Failure> {
    let first = match segment.events.recv().await {
        Some(Event::Fail(error)) => return Err(error),
        Some(event) => event,
        None => return Err(Failure::api("ACP turn ended without a result")),
    };
    let (sender, receiver) = mpsc::channel(32);
    tokio::spawn(async move {
        if send_frame(&sender, Frames::start(&segment.meta))
            .await
            .is_err()
        {
            return;
        }
        let mut frames = Frames::default();
        let mut next = Some(first);
        loop {
            let event = if let Some(event) = next.take() {
                event
            } else {
                tokio::select! {
                    _ = sender.closed() => return,
                    event = segment.events.recv() => match event {
                        Some(event) => event,
                        None => Event::Fail(Failure::api("ACP turn ended without a result")),
                    },
                }
            };
            let terminal = matches!(event, Event::Finish(_, _) | Event::Fail(_));
            for frame in frames.event(event) {
                if send_frame(&sender, frame).await.is_err() {
                    return;
                }
            }
            if terminal {
                return;
            }
        }
    });
    let mut response = Sse::new(ReceiverStream::new(receiver))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response();
    response
        .headers_mut()
        .insert("x-accel-buffering", HeaderValue::from_static("no"));
    Ok(response)
}

async fn send_frame(
    sender: &mpsc::Sender<Result<SseEvent, Infallible>>,
    value: Value,
) -> Result<(), ()> {
    let name = value["type"].as_str().ok_or(())?;
    sender
        .send(Ok(SseEvent::default().event(name).data(value.to_string())))
        .await
        .map_err(|_| ())
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let mut response = (status, Json(self.envelope())).into_response();
        if let Some(retry) = self.retry_after {
            if let Ok(header) = HeaderValue::from_str(&retry.to_string()) {
                response.headers_mut().insert(header::RETRY_AFTER, header);
            }
        }
        response
    }
}
