//! Process-wide telemetry for signed S3 HTTP read attempts, including cancelled reads.

use futures::{StreamExt, stream};
use http::header::{AUTHORIZATION, CONTENT_LENGTH, RANGE};
use http::{Method, Request, Response, StatusCode};
use opendal::layers::HttpClientLayer;
use opendal::raw::{HttpBody, HttpClient, HttpFetch};
use opendal::{Buffer, Operator};
use std::task::Poll;

pub(crate) fn observe(operator: Operator) -> Operator {
    let client = ObservedClient(HttpClient::default());
    operator.layer(HttpClientLayer::new(HttpClient::with(client)))
}

struct ObservedClient(HttpClient);

impl HttpFetch for ObservedClient {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let Some(mut read) = Read::start(&request) else {
            return self.0.fetch(request).await;
        };
        let response = self.0.fetch(request).await?;
        let (parts, body) = response.into_parts();
        let expected = match read.method {
            "HEAD" => Some(0),
            _ => parts
                .headers
                .get(CONTENT_LENGTH)
                .and_then(|h| h.to_str().ok()?.parse().ok()),
        };
        if parts.headers.contains_key("x-amz-request-id") {
            metrics::counter!("siglake_s3_http_receipts_total", "method" => read.method)
                .increment(1);
        }
        metrics::counter!("siglake_s3_http_responses_total", "method" => read.method,
            "status" => parts.status.as_u16().to_string())
        .increment(1);
        if let Some(n) = expected {
            metrics::counter!("siglake_s3_http_offered_bytes_total", "method" => read.method)
                .increment(n);
        }
        if parts.status != StatusCode::PARTIAL_CONTENT {
            read.range_bound = None;
        }
        read.received_headers = true;
        read.expected = expected;
        if expected == Some(0) {
            read.complete = true;
            return Ok(Response::from_parts(parts, body));
        }
        let body = body.map_inner(|mut source| {
            Box::new(stream::poll_fn(move |cx| {
                let item = source.poll_next_unpin(cx);
                if let Poll::Ready(item) = &item {
                    read.observe(item.as_ref());
                }
                item
            }))
        });
        Ok(Response::from_parts(parts, body))
    }
}

struct Read {
    method: &'static str,
    received_headers: bool,
    expected: Option<u64>,
    range_bound: Option<u64>,
    consumed: u64,
    complete: bool,
    failed: bool,
}

impl Read {
    fn observe(&mut self, part: Option<&opendal::Result<Buffer>>) {
        match part {
            Some(Ok(data)) => {
                self.consumed += data.len() as u64;
                self.complete = self.expected == Some(self.consumed);
            }
            Some(Err(_)) => self.failed = true,
            None => {
                self.complete = !self.failed && self.expected.is_none_or(|n| n == self.consumed)
            }
        }
    }

    fn start(request: &Request<Buffer>) -> Option<Self> {
        let method = match *request.method() {
            Method::GET => "GET",
            Method::HEAD => "HEAD",
            _ => return None,
        };
        // The same client can also fetch credentials. Only include S3-signed requests.
        let auth = request.headers().get(AUTHORIZATION)?.to_str().ok()?;
        if !auth.contains("/s3/aws4_request") {
            return None;
        }
        metrics::counter!("siglake_s3_http_attempts_total", "method" => method).increment(1);
        metrics::gauge!("siglake_s3_http_in_flight", "method" => method).increment(1.0);
        let range_bound = request
            .headers()
            .get(RANGE)
            .and_then(|h| closed_range_length(h.to_str().ok()?));
        if let Some(bytes) = range_bound {
            metrics::counter!("siglake_s3_http_requested_range_bytes_total", "method" => method)
                .increment(bytes);
        }
        Some(Self {
            method,
            received_headers: false,
            expected: (method == "HEAD").then_some(0),
            range_bound,
            consumed: 0,
            complete: false,
            failed: false,
        })
    }
}

impl Drop for Read {
    fn drop(&mut self) {
        let outcome = if self.failed {
            "body_error"
        } else if self.complete {
            "complete"
        } else if self.received_headers {
            "body_unfinished"
        } else {
            "before_headers"
        };
        metrics::counter!("siglake_s3_http_closed_total", "method" => self.method,
            "outcome" => outcome)
        .increment(1);
        // Charge each response once. A finite signed range bounds a cancelled S3 GET
        // even when its response headers never reach the client.
        let bound = self
            .expected
            .or_else(|| self.complete.then_some(self.consumed))
            .or(self.range_bound);
        if let Some(bytes) = bound {
            metrics::counter!("siglake_s3_http_bounded_responses_total", "method" => self.method)
                .increment(1);
            metrics::counter!("siglake_s3_http_upper_bytes_total", "method" => self.method)
                .increment(bytes.max(self.consumed));
        } else {
            metrics::counter!("siglake_s3_http_unknown_bounds_total", "method" => self.method)
                .increment(1);
        }
        metrics::counter!("siglake_s3_http_consumed_bytes_total", "method" => self.method)
            .increment(self.consumed);
        metrics::gauge!("siglake_s3_http_in_flight", "method" => self.method).decrement(1.0);
    }
}

fn closed_range_length(header: &str) -> Option<u64> {
    let (first, last) = header.strip_prefix("bytes=")?.split_once('-')?;
    last.parse::<u64>()
        .ok()?
        .checked_sub(first.parse().ok()?)?
        .checked_add(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{FutureExt, future};
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use opendal::raw::oio::Read as _;

    struct Origin;
    impl HttpFetch for Origin {
        async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            if req.uri().path() == "/pending" {
                return future::pending().await;
            }
            let chunks = [Ok(Buffer::from(vec![0; 4])), Ok(Buffer::from(vec![1; 4]))];
            Ok(Response::builder()
                .status(206)
                .header(CONTENT_LENGTH, 8)
                .header("x-amz-request-id", "local-receipt")
                .body(HttpBody::new(stream::iter(chunks), Some(8)))
                .unwrap())
        }
    }

    fn signed(path: &str) -> Request<Buffer> {
        Request::builder().uri(path)
            .header(AUTHORIZATION, "AWS4-HMAC-SHA256 Credential=demo/20000101/test/s3/aws4_request, SignedHeaders=range")
            .header(RANGE, "bytes=10-17")
            .body(Buffer::default()).unwrap()
    }

    #[tokio::test]
    async fn records_partial_bodies_and_cancellation_before_headers() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let client = ObservedClient(HttpClient::with(Origin));
        assert!(client.fetch(signed("/pending")).now_or_never().is_none());
        let mut unbounded = signed("/pending");
        unbounded.headers_mut().remove(RANGE);
        assert!(client.fetch(unbounded).now_or_never().is_none());
        let mut body = client.fetch(signed("/partial")).await.unwrap().into_body();
        assert_eq!(body.read().await.unwrap().len(), 4);
        drop(body);
        let mut body = client.fetch(signed("/complete")).await.unwrap().into_body();
        assert_eq!(body.read_all().await.unwrap().len(), 8);
        drop(body);
        let mut unsigned = signed("/credentials");
        unsigned.headers_mut().remove(AUTHORIZATION);
        drop(client.fetch(unsigned).await.unwrap());
        let snapshot = snapshotter.snapshot().into_vec();
        let counter = |name: &str, outcome: Option<&str>| {
            snapshot.iter().find_map(|(k, _, _, v)| {
                let matches = outcome.is_none_or(|s| {
                    k.key()
                        .labels()
                        .any(|l| l.key() == "outcome" && l.value() == s)
                });
                if k.key().name() == name
                    && matches
                    && let DebugValue::Counter(n) = v
                {
                    return Some(*n);
                }
                None
            })
        };
        assert_eq!(counter("siglake_s3_http_attempts_total", None), Some(4));
        assert_eq!(
            counter("siglake_s3_http_requested_range_bytes_total", None),
            Some(24)
        );
        assert_eq!(counter("siglake_s3_http_receipts_total", None), Some(2));
        assert_eq!(
            counter("siglake_s3_http_offered_bytes_total", None),
            Some(16)
        );
        assert_eq!(
            counter("siglake_s3_http_consumed_bytes_total", None),
            Some(12)
        );
        assert_eq!(
            counter("siglake_s3_http_bounded_responses_total", None),
            Some(3)
        );
        assert_eq!(counter("siglake_s3_http_upper_bytes_total", None), Some(24));
        assert_eq!(
            counter("siglake_s3_http_unknown_bounds_total", None),
            Some(1)
        );
        assert_eq!(
            counter("siglake_s3_http_closed_total", Some("before_headers")),
            Some(2)
        );
        for outcome in ["body_unfinished", "complete"] {
            assert_eq!(
                counter("siglake_s3_http_closed_total", Some(outcome)),
                Some(1)
            );
        }
    }

    #[test]
    fn range_size_requires_finite_unambiguous_bounds() {
        assert_eq!(closed_range_length("bytes=0-0"), Some(1));
        for invalid in [
            "bytes=-20",
            "bytes=40-",
            "bytes=8-6",
            "bytes=1-2,8-10",
            "bytes=0-18446744073709551615",
        ] {
            assert_eq!(closed_range_length(invalid), None);
        }
    }
}
