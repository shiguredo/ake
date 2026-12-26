//! ソース上の位置。

/// ソースのバイト位置の範囲。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    /// 開始位置。
    start: usize,
    /// 終了位置。
    end: usize,
}

impl Span {
    /// 開始位置と終了位置から作る。
    ///
    /// 開始位置が終了位置より後になる場合は、呼び出し側の誤りとして扱う。
    pub fn new(start: usize, end: usize) -> Self {
        debug_assert!(start <= end, "span start must not exceed span end");
        Self { start, end }
    }

    /// 開始位置を返す。
    pub fn start(self) -> usize {
        self.start
    }

    /// 終了位置を返す。
    pub fn end(self) -> usize {
        self.end
    }

    /// バイト長を返す。
    pub fn len(self) -> usize {
        self.end - self.start
    }

    /// 空の範囲かどうかを返す。
    pub fn is_empty(self) -> bool {
        self.start == self.end
    }

    /// 2 つの範囲を包む範囲を返す。
    pub fn join(self, other: Self) -> Self {
        Self {
            start: self.start.min(other.start),
            end: self.end.max(other.end),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Span;

    #[test]
    fn span_reports_length_and_emptiness() {
        // 範囲の長さと空かどうかを返す
        let span = Span::new(3, 8);
        assert_eq!(span.start(), 3, "開始位置");
        assert_eq!(span.end(), 8, "終了位置");
        assert_eq!(span.len(), 5, "長さ");
        assert!(!span.is_empty(), "空ではない");
        assert!(Span::new(4, 4).is_empty(), "同じ位置は空");
    }

    #[test]
    fn join_covers_both_spans() {
        // 2 つの範囲を包む範囲を返す
        let joined = Span::new(3, 8).join(Span::new(1, 4));
        assert_eq!(joined, Span::new(1, 8), "両方を包む範囲");
    }
}
