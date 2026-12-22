//! HyperLogLog commands (`PFADD`, `PFCOUNT`, `PFMERGE`).

use crate::connection::{Client, ClientError};
use crate::decode;
use crate::frame_builder;

impl Client {
    /// Adds `elements` to the HyperLogLog stored at `key` (`PFADD`).
    ///
    /// Returns `true` if at least one internal register was altered, or `false`
    /// otherwise. Passing an empty slice creates an empty HyperLogLog if `key`
    /// does not already exist.
    pub async fn pfadd<V: AsRef<[u8]>>(
        &mut self,
        key: &str,
        elements: &[V],
    ) -> Result<bool, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"PFADD", key, elements))
            .await?;
        decode::bool_flag(frame)
    }

    /// Returns the approximated cardinality of the HyperLogLog(s) at `keys`
    /// (`PFCOUNT`).
    ///
    /// When multiple keys are provided, returns the approximated cardinality of
    /// their union.
    pub async fn pfcount(&mut self, keys: &[&str]) -> Result<i64, ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_args(b"PFCOUNT", keys))
            .await?;
        decode::integer(frame)
    }

    /// Merges the HyperLogLogs at `sources` into `dest` (`PFMERGE`).
    ///
    /// Passing an empty `sources` slice creates an empty HyperLogLog at `dest`
    /// if it does not already exist.
    pub async fn pfmerge(&mut self, dest: &str, sources: &[&str]) -> Result<(), ClientError> {
        let frame = self
            .send_frame(frame_builder::cmd_key_args(b"PFMERGE", dest, sources))
            .await?;
        decode::ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use crate::{Client, ClientError};

    #[tokio::test]
    async fn pfadd_pfcount_pfmerge_wire_encoding_and_decoding() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 512];

            // 1. PFADD hll a b -> :1
            let n = sock.read(&mut buf).await.unwrap();
            assert_eq!(
                &buf[..n],
                b"*4\r\n$5\r\nPFADD\r\n$3\r\nhll\r\n$1\r\na\r\n$1\r\nb\r\n"
            );
            sock.write_all(b":1\r\n").await.unwrap();

            // 2. PFADD hll (empty elements) -> :0
            let n = sock.read(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"*2\r\n$5\r\nPFADD\r\n$3\r\nhll\r\n");
            sock.write_all(b":0\r\n").await.unwrap();

            // 3. PFCOUNT hll hll2 -> :42
            let n = sock.read(&mut buf).await.unwrap();
            assert_eq!(
                &buf[..n],
                b"*3\r\n$7\r\nPFCOUNT\r\n$3\r\nhll\r\n$4\r\nhll2\r\n"
            );
            sock.write_all(b":42\r\n").await.unwrap();

            // 4. PFMERGE dst hll hll2 -> +OK
            let n = sock.read(&mut buf).await.unwrap();
            assert_eq!(
                &buf[..n],
                b"*4\r\n$7\r\nPFMERGE\r\n$3\r\ndst\r\n$3\r\nhll\r\n$4\r\nhll2\r\n"
            );
            sock.write_all(b"+OK\r\n").await.unwrap();

            // 5. WRONGTYPE error surfaces as ClientError::Server
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(b"-WRONGTYPE Key is not a valid HyperLogLog string value.\r\n")
                .await
                .unwrap();
        });

        let mut client = Client::connect("127.0.0.1", port).await.unwrap();
        assert!(client.pfadd("hll", &["a", "b"]).await.unwrap());
        assert!(!client.pfadd::<&str>("hll", &[]).await.unwrap());
        assert_eq!(client.pfcount(&["hll", "hll2"]).await.unwrap(), 42);
        client.pfmerge("dst", &["hll", "hll2"]).await.unwrap();

        let err = client.pfcount(&["not_hll"]).await.unwrap_err();
        assert!(matches!(err, ClientError::Server(msg) if msg.contains("WRONGTYPE")));

        client.disconnect().await;
        server.await.unwrap();
    }
}
