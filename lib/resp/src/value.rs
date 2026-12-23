/// One decoded reply.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// `+text`.
    Simple(Vec<u8>),
    /// `-text` or a RESP3 bulk error; see [`crate::ServerError::parse`].
    Error(Vec<u8>),
    /// `:n`.
    Integer(i64),
    /// `$n`.
    Bulk(Vec<u8>),
    /// The null of either version: `$-1`, `*-1` or `_`.
    Null,
    /// `#t` or `#f`.
    Boolean(bool),
    /// `,n`, also `inf`, `-inf` and `nan`.
    Double(f64),
    /// `(n`, as its digits.
    BigNumber(Vec<u8>),
    /// `=n`, a string with a three byte format.
    Verbatim {
        /// `txt` or `mkd`.
        format: [u8; 3],
        /// The text after the colon.
        data: Vec<u8>,
    },
    /// `*n`.
    Array(Vec<Value>),
    /// `%n`, in wire order.
    Map(Vec<(Value, Value)>),
    /// `~n`, in wire order.
    Set(Vec<Value>),
    /// `>n`, a message outside the request and reply order.
    Push(Vec<Value>),
}
