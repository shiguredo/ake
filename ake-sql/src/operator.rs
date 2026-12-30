//! SQL の演算子。

/// 二項演算子。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    /// 等しい。
    Eq,
    /// 等しくない。
    NotEq,
    /// より小さい。
    Lt,
    /// 以下。
    Lte,
    /// より大きい。
    Gt,
    /// 以上。
    Gte,
    /// NULL を安全に比較して異なる。
    IsDistinctFrom,
    /// NULL を安全に比較して異ならない。
    IsNotDistinctFrom,
    /// 論理積。
    And,
    /// 論理和。
    Or,
    /// 加算。
    Add,
    /// 減算。
    Sub,
    /// 乗算。
    Mul,
    /// 浮動小数点の除算。
    Div,
    /// 整数の除算。
    IntDiv,
    /// 剰余。
    Mod,
    /// 文字列またはバイト列の連結。
    Concat,
}

impl BinaryOp {
    /// 比較演算子かどうかを返す。
    pub fn is_comparison(self) -> bool {
        matches!(
            self,
            Self::Eq
                | Self::NotEq
                | Self::Lt
                | Self::Lte
                | Self::Gt
                | Self::Gte
                | Self::IsDistinctFrom
                | Self::IsNotDistinctFrom
        )
    }

    /// 論理演算子かどうかを返す。
    pub fn is_logical(self) -> bool {
        matches!(self, Self::And | Self::Or)
    }

    /// 算術演算子かどうかを返す。
    pub fn is_arithmetic(self) -> bool {
        matches!(
            self,
            Self::Add | Self::Sub | Self::Mul | Self::Div | Self::IntDiv | Self::Mod
        )
    }

    /// SQL での表記を返す。
    pub fn symbol(self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::NotEq => "<>",
            Self::Lt => "<",
            Self::Lte => "<=",
            Self::Gt => ">",
            Self::Gte => ">=",
            Self::IsDistinctFrom => "IS DISTINCT FROM",
            Self::IsNotDistinctFrom => "IS NOT DISTINCT FROM",
            Self::And => "AND",
            Self::Or => "OR",
            Self::Add => "+",
            Self::Sub => "-",
            Self::Mul => "*",
            Self::Div => "/",
            Self::IntDiv => "//",
            Self::Mod => "%",
            Self::Concat => "||",
        }
    }
}

/// 単項演算子。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    /// 論理否定。
    Not,
    /// 符号反転。
    Neg,
    /// 符号を保つ。
    Plus,
}

impl UnaryOp {
    /// SQL での表記を返す。
    pub fn symbol(self) -> &'static str {
        match self {
            Self::Not => "NOT",
            Self::Neg => "-",
            Self::Plus => "+",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BinaryOp, UnaryOp};

    #[test]
    fn operator_categories_are_disjoint() {
        // 比較、論理、算術の演算子が正しく分類される
        for op in [
            BinaryOp::Eq,
            BinaryOp::NotEq,
            BinaryOp::Lt,
            BinaryOp::Lte,
            BinaryOp::Gt,
            BinaryOp::Gte,
            BinaryOp::IsDistinctFrom,
            BinaryOp::IsNotDistinctFrom,
        ] {
            assert!(
                op.is_comparison(),
                "比較演算子と判定される: {}",
                op.symbol()
            );
            assert!(!op.is_logical(), "比較演算子は論理演算子ではない");
            assert!(!op.is_arithmetic(), "比較演算子は算術演算子ではない");
        }
        for op in [BinaryOp::And, BinaryOp::Or] {
            assert!(op.is_logical(), "論理演算子と判定される: {}", op.symbol());
            assert!(!op.is_comparison(), "論理演算子は比較演算子ではない");
            assert!(!op.is_arithmetic(), "論理演算子は算術演算子ではない");
        }
        for op in [
            BinaryOp::Add,
            BinaryOp::Sub,
            BinaryOp::Mul,
            BinaryOp::Div,
            BinaryOp::IntDiv,
            BinaryOp::Mod,
        ] {
            assert!(
                op.is_arithmetic(),
                "算術演算子と判定される: {}",
                op.symbol()
            );
            assert!(!op.is_comparison(), "算術演算子は比較演算子ではない");
            assert!(!op.is_logical(), "算術演算子は論理演算子ではない");
        }
    }

    #[test]
    fn symbols_match_sql_spelling() {
        // SQL の表記が正しい
        assert_eq!(BinaryOp::Eq.symbol(), "=", "等号の表記");
        assert_eq!(BinaryOp::NotEq.symbol(), "<>", "不等号の表記");
        assert_eq!(
            BinaryOp::IsDistinctFrom.symbol(),
            "IS DISTINCT FROM",
            "NULL 安全な比較の表記"
        );
        assert_eq!(
            BinaryOp::IsNotDistinctFrom.symbol(),
            "IS NOT DISTINCT FROM",
            "NULL 安全な比較の否定の表記"
        );
        assert_eq!(BinaryOp::IntDiv.symbol(), "//", "整数除算の表記");
        assert_eq!(BinaryOp::Concat.symbol(), "||", "連結の表記");
        assert_eq!(UnaryOp::Not.symbol(), "NOT", "論理否定の表記");
        assert_eq!(UnaryOp::Neg.symbol(), "-", "符号反転の表記");
        assert_eq!(UnaryOp::Plus.symbol(), "+", "単項加算の表記");
    }
}
