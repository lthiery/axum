//! HTTP body utilities.

mod unknown;
pub(crate) use unknown::Unknown;

use crate::{BoxError, Error};
use bytes::Bytes;
use futures_core::{Stream, TryStream};
use http_body::{Body as _, Frame};
use pin_project_lite::pin_project;
use std::any::Any;
use std::fmt;
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use sync_wrapper::SyncWrapper;

type BoxBody = Pin<Box<dyn ErasedBody>>;

/// A type-erased body that still knows the type it was made from.
trait ErasedBody: http_body::Body<Data = Bytes, Error = Error> + Send {
    /// The body given to [`Body::new`].
    fn as_any(&self) -> &dyn Any;
}

impl fmt::Debug for dyn ErasedBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Body").finish_non_exhaustive()
    }
}

pin_project! {
    /// Maps the error of `B` to [`Error`], so that [`ErasedBody::as_any`] can
    /// hand out `B` itself rather than a combinator around it.
    struct MapError<B> {
        #[pin]
        body: B,
    }
}

impl<B> http_body::Body for MapError<B>
where
    B: http_body::Body<Data = Bytes>,
    B::Error: Into<BoxError>,
{
    type Data = Bytes;
    type Error = Error;

    #[inline]
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.project().body.poll_frame(cx).map_err(Error::new)
    }

    #[inline]
    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }

    #[inline]
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
}

impl<B> ErasedBody for MapError<B>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    fn as_any(&self) -> &dyn Any {
        &self.body
    }
}

fn boxed<B>(body: B) -> BoxBody
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    Box::pin(MapError { body })
}

pub(crate) fn try_downcast<T, K>(k: K) -> Result<T, K>
where
    T: 'static,
    K: Send + 'static,
{
    let mut k = Some(k);
    if let Some(k) = <dyn std::any::Any>::downcast_mut::<Option<T>>(&mut k) {
        Ok(k.take().unwrap())
    } else {
        Err(k.unwrap())
    }
}

/// The body type used in axum requests and responses.
#[must_use]
#[derive(Debug)]
pub struct Body(BoxBody);

impl Body {
    /// Create a new `Body` that wraps another [`http_body::Body`].
    pub fn new<B>(body: B) -> Self
    where
        B: http_body::Body<Data = Bytes> + Send + 'static,
        B::Error: Into<BoxError>,
    {
        try_downcast(body).unwrap_or_else(|body| Self(boxed(body)))
    }

    /// Returns a reference to the body this `Body` was created from, if it is
    /// of type `B`.
    ///
    /// This lets a server or a handler recognize a body type of its own, for
    /// instance to take a faster path than polling it for frames.
    ///
    /// Only the body given to [`Body::new`] is considered. A body that has been
    /// wrapped since, by a combinator or by middleware, is a different type
    /// and is not found. Passing a `Body` to [`Body::new`] does not wrap it.
    ///
    /// # Example
    ///
    /// ```
    /// use axum_core::body::Body;
    /// use bytes::Bytes;
    /// use http_body_util::{BodyExt, Empty, Full};
    ///
    /// let body = Body::new(Full::new(Bytes::from("hello")));
    /// assert!(body.downcast_ref::<Full<Bytes>>().is_some());
    /// assert!(body.downcast_ref::<Empty<Bytes>>().is_none());
    ///
    /// let wrapped = Body::new(body.map_frame(|frame| frame));
    /// assert!(wrapped.downcast_ref::<Full<Bytes>>().is_none());
    /// ```
    #[must_use]
    pub fn downcast_ref<B: 'static>(&self) -> Option<&B> {
        self.0.as_ref().get_ref().as_any().downcast_ref()
    }

    /// Create an empty body.
    pub fn empty() -> Self {
        Self::new(http_body_util::Empty::new())
    }

    /// Create a body of unknown size.
    ///
    /// This is useful in cases where a body is required to construct a
    /// response, but the size of the body is not known.
    ///
    /// For example, this can be used to respond to `HEAD` requests,
    /// for which the body of the corresponding `GET` request would be expensive
    /// to compute. Note that this particular case is also mentioned in
    /// [RFC 9110 (Section 9.3.2, Paragraph 2)].
    ///
    /// The most notable difference compared to an empty body as returned by
    /// [`Body::empty`] lies in the upper bound returned by [`Body::size_hint`]:
    /// The upper bound of the size of an empty body is 0 bytes, while there
    /// is no upper bound for the size of an unknown body.
    ///
    /// Other than the size hint, an unknown body behaves like an empty body,
    /// i.e., [`Body::is_end_stream`] returns `true`, and when polled via
    /// [`Body::poll_frame`], it immediately returns `Poll::Ready(None)`.
    ///
    /// [RFC 9110 (Section 9.3.2, Paragraph 2)]: https://datatracker.ietf.org/doc/html/rfc9110#section-9.3.2-2
    pub fn unknown() -> Self {
        Self::new(Unknown::new())
    }

    /// Create a new `Body` from a [`Stream`].
    ///
    /// [`Stream`]: https://docs.rs/futures-core/latest/futures_core/stream/trait.Stream.html
    pub fn from_stream<S>(stream: S) -> Self
    where
        S: TryStream + Send + 'static,
        S::Ok: Into<Bytes>,
        S::Error: Into<BoxError>,
    {
        Self::new(StreamBody {
            stream: SyncWrapper::new(stream),
        })
    }

    /// Convert the body into a [`Stream`] of data frames.
    ///
    /// Non-data frames (such as trailers) will be discarded. Use [`http_body_util::BodyStream`] if
    /// you need a [`Stream`] of all frame types.
    ///
    /// [`http_body_util::BodyStream`]: https://docs.rs/http-body-util/latest/http_body_util/struct.BodyStream.html
    pub fn into_data_stream(self) -> BodyDataStream {
        BodyDataStream { inner: self }
    }
}

impl Default for Body {
    fn default() -> Self {
        Self::empty()
    }
}

impl From<()> for Body {
    fn from(_: ()) -> Self {
        Self::empty()
    }
}

macro_rules! body_from_impl {
    ($ty:ty) => {
        impl From<$ty> for Body {
            fn from(buf: $ty) -> Self {
                Self::new(http_body_util::Full::from(buf))
            }
        }
    };
}

body_from_impl!(&'static [u8]);
body_from_impl!(std::borrow::Cow<'static, [u8]>);
body_from_impl!(Vec<u8>);

body_from_impl!(&'static str);
body_from_impl!(std::borrow::Cow<'static, str>);
body_from_impl!(String);

body_from_impl!(Bytes);

impl http_body::Body for Body {
    type Data = Bytes;
    type Error = Error;

    #[inline]
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.0).poll_frame(cx)
    }

    #[inline]
    fn size_hint(&self) -> http_body::SizeHint {
        self.0.size_hint()
    }

    #[inline]
    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }
}

/// A stream of data frames.
///
/// Created with [`Body::into_data_stream`].
#[must_use]
#[derive(Debug)]
pub struct BodyDataStream {
    inner: Body,
}

impl Stream for BodyDataStream {
    type Item = Result<Bytes, Error>;

    #[inline]
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match ready!(Pin::new(&mut self.inner).poll_frame(cx)?) {
                Some(frame) => match frame.into_data() {
                    Ok(data) => return Poll::Ready(Some(Ok(data))),
                    Err(_frame) => {}
                },
                None => return Poll::Ready(None),
            }
        }
    }
}

impl http_body::Body for BodyDataStream {
    type Data = Bytes;
    type Error = Error;

    #[inline]
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    #[inline]
    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    #[inline]
    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

pin_project! {
    struct StreamBody<S> {
        #[pin]
        stream: SyncWrapper<S>,
    }
}

impl<S> http_body::Body for StreamBody<S>
where
    S: TryStream,
    S::Ok: Into<Bytes>,
    S::Error: Into<BoxError>,
{
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let stream = self.project().stream.get_pin_mut();
        match ready!(stream.try_poll_next(cx)) {
            Some(Ok(chunk)) => Poll::Ready(Some(Ok(Frame::data(chunk.into())))),
            Some(Err(err)) => Poll::Ready(Some(Err(Error::new(err)))),
            None => Poll::Ready(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::marker::PhantomPinned;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use bytes::Bytes;
    use futures_core::Stream;
    use http_body::Frame;
    use http_body_util::{BodyExt, Empty, Full};
    use pin_project_lite::pin_project;

    use crate::body::{try_downcast, Body};

    pin_project! {
        /// Yields one frame, then an error. Checks that it is never moved
        /// once polled, which `Body` must guarantee since it is `!Unpin`.
        struct Pinned {
            address: Option<usize>,
            polls: usize,
            #[pin]
            _pinned: PhantomPinned,
        }
    }

    impl Pinned {
        fn new() -> Self {
            Self {
                address: None,
                polls: 0,
                _pinned: PhantomPinned,
            }
        }
    }

    impl http_body::Body for Pinned {
        type Data = Bytes;
        type Error = std::io::Error;

        fn poll_frame(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            let address = std::ptr::from_ref(&*self) as usize;
            let this = self.project();
            assert_eq!(*this.address.get_or_insert(address), address);
            *this.polls += 1;
            Poll::Ready(match *this.polls {
                1 => Some(Ok(Frame::data(Bytes::from_static(b"data")))),
                2 => Some(Err(std::io::Error::other("oops"))),
                _ => None,
            })
        }
    }

    #[test]
    fn downcast_ref() {
        let body = Body::new(Full::new(Bytes::from("hello")));
        assert!(body.downcast_ref::<Full<Bytes>>().is_some());
        assert!(body.downcast_ref::<Empty<Bytes>>().is_none());
        assert!(body.downcast_ref::<Body>().is_none());
    }

    #[test]
    fn downcast_ref_does_not_look_through_wrappers() {
        let body = Body::new(Full::new(Bytes::from("hello")));
        let wrapped = Body::new(body.map_frame(|frame| frame));
        assert!(wrapped.downcast_ref::<Full<Bytes>>().is_none());
    }

    #[test]
    fn downcast_ref_after_rewrapping_in_body() {
        let body = Body::new(Pinned::new());
        let address = std::ptr::from_ref(body.downcast_ref::<Pinned>().unwrap());
        let body = Body::new(body);
        assert_eq!(
            std::ptr::from_ref(body.downcast_ref::<Pinned>().unwrap()),
            address
        );
    }

    #[tokio::test]
    async fn downcast_ref_of_a_polled_body() {
        let mut body = Body::new(Pinned::new());

        let frame = body.frame().await.unwrap().unwrap();
        assert_eq!(frame.into_data().unwrap(), "data");
        let inner = body.downcast_ref::<Pinned>().unwrap();
        assert_eq!(inner.polls, 1);
        assert_eq!(inner.address, Some(std::ptr::from_ref(inner) as usize));

        // Moving the `Body` does not move what it wraps.
        let mut body = Box::new(body);
        let error = body.frame().await.unwrap().unwrap_err();
        assert_eq!(error.to_string(), "oops");
        assert_eq!(body.downcast_ref::<Pinned>().unwrap().polls, 2);
        assert!(body.frame().await.is_none());
    }

    #[test]
    fn test_try_downcast() {
        assert_eq!(try_downcast::<i32, _>(5_u32), Err(5_u32));
        assert_eq!(try_downcast::<i32, _>(5_i32), Ok(5_i32));
    }

    #[test]
    fn data_stream_size_hints() {
        let stream = Body::empty().into_data_stream();
        assert_eq!(Stream::size_hint(&stream), (0, None));
        let body_hint = http_body::Body::size_hint(&stream);
        assert_eq!(body_hint.lower(), 0);
        assert_eq!(body_hint.upper(), Some(0));

        let stream = Body::from("hello").into_data_stream();
        assert_eq!(Stream::size_hint(&stream), (0, None));
        let body_hint = http_body::Body::size_hint(&stream);
        assert_eq!(body_hint.lower(), 5);
        assert_eq!(body_hint.upper(), Some(5));

        let stream = Body::from_stream(stream).into_data_stream();
        assert_eq!(Stream::size_hint(&stream), (0, None));
        let body_hint = http_body::Body::size_hint(&stream);
        assert_eq!(body_hint.lower(), 0);
        assert_eq!(body_hint.upper(), None);
    }
}
