//! SQL の整形。
//!
//! トークンの並びを保ったまま、節ごとの改行とインデントを決める。式の整形は
//! 括弧、CASE、サブクエリ、コメントを単位にして、収まる場合は 1 行に残す。

use alloc::string::String;
use alloc::vec::Vec;

use ake_sql::syntax::lexer::SyntaxKind;

use crate::format::FormatError;
use crate::options::FormatOptions;
use crate::token::{Token, tokenize};

/// SQL を整形する。
///
/// 字句解析に失敗した場合は最初のエラーを返す。
pub(crate) fn format_source(source: &str, options: &FormatOptions) -> Result<String, FormatError> {
    let tokens = tokenize(source)?;
    let mut formatter = Formatter {
        options,
        writer: Writer::new(options.indent_width),
    };
    formatter.format_tokens(&tokens);
    Ok(formatter.writer.finish())
}

/// 整形の状態。
struct Formatter<'options> {
    /// 設定。
    options: &'options FormatOptions,
    /// 出力先。
    writer: Writer,
}

impl<'options> Formatter<'options> {
    /// トークン列を文ごとに分けて整形する。
    ///
    /// 深さ 0 のセミコロンで文を区切る。文の間は改行 1 つで区切る。
    fn format_tokens(&mut self, tokens: &[Token<'_>]) {
        let mut start = 0;
        while start < tokens.len() {
            let end = find_statement_end(tokens, start);
            self.format_statement(&tokens[start..end], 0);
            start = end;
            if start < tokens.len() {
                self.writer.ensure_newline();
            }
        }
    }

    /// 先頭のコメントを書き、残りのトークンを返す。
    fn write_leading_comments<'a, 'text>(
        &mut self,
        tokens: &'a [Token<'text>],
        indent: usize,
    ) -> &'a [Token<'text>] {
        let mut index = 0;
        while index < tokens.len() && tokens[index].is_comment() {
            if !self.writer.is_line_start() {
                self.writer.ensure_newline();
            }
            self.writer.write(tokens[index].text, indent);
            self.writer.ensure_newline();
            index += 1;
        }
        &tokens[index..]
    }

    /// 1 つの文を整形する。
    fn format_statement(&mut self, tokens: &[Token<'_>], indent: usize) {
        let tokens = self.write_leading_comments(tokens, indent);
        let Some(first) = tokens.first() else {
            return;
        };
        if first.is_keyword("WITH") {
            self.format_with(tokens, indent);
        } else if first.is_keyword("SELECT") {
            self.format_select_branches(tokens, indent);
        } else {
            self.format_generic_statement(tokens, indent);
        }
    }

    /// 集合演算で分かれた SELECT の枝を整形する。
    ///
    /// 深さ 0 の `UNION`、`INTERSECT`、`EXCEPT` を演算子として、それぞれの枝を
    /// 文として整形する。演算子は単独の行に置く。
    fn format_select_branches(&mut self, tokens: &[Token<'_>], indent: usize) {
        let operators = find_set_operators(tokens);
        if operators.is_empty() {
            self.write_select_core_after_comments(tokens, indent);
            return;
        }
        let mut start = 0;
        for operator_index in operators {
            self.format_select_branch(&tokens[start..operator_index], indent);
            self.writer.ensure_newline();
            let mut operator_end = operator_index + 1;
            self.writer.write(tokens[operator_index].text, indent);
            if let Some(next) = tokens.get(operator_end)
                && next.is_word()
                && next.is_any_keyword(&["ALL", "DISTINCT"])
            {
                self.writer.space();
                self.writer.write(next.text, indent);
                operator_end += 1;
            }
            self.writer.ensure_newline();
            start = operator_end;
        }
        self.format_select_branch(&tokens[start..], indent);
    }

    /// 集合演算の枝を 1 つ整形する。
    ///
    /// 枝は SELECT で始まる。WITH を含む枝も受け付ける。
    fn format_select_branch(&mut self, tokens: &[Token<'_>], indent: usize) {
        let tokens = self.write_leading_comments(tokens, indent);
        let Some(first) = tokens.first() else {
            return;
        };
        if first.is_keyword("WITH") {
            self.format_with(tokens, indent);
        } else if first.is_keyword("SELECT") {
            self.format_select_core(tokens, indent);
        } else {
            self.format_generic_statement(tokens, indent);
        }
    }

    /// 先頭のコメントを除いて SELECT の本体を整形する。
    fn write_select_core_after_comments(&mut self, tokens: &[Token<'_>], indent: usize) {
        let tokens = self.write_leading_comments(tokens, indent);
        if tokens
            .first()
            .is_some_and(|token| token.is_keyword("SELECT"))
        {
            self.format_select_core(tokens, indent);
        } else if !tokens.is_empty() {
            self.format_generic_statement(tokens, indent);
        }
    }

    /// WITH 句と本体の SELECT を整形する。
    fn format_with(&mut self, tokens: &[Token<'_>], indent: usize) {
        let Some(main_select) = find_top_level_keyword(tokens, 1, "SELECT") else {
            self.format_generic_statement(tokens, indent);
            return;
        };

        self.writer.write(tokens[0].text, indent);
        let mut cte_start = 1;
        if tokens
            .get(1)
            .is_some_and(|token| token.is_keyword("RECURSIVE"))
        {
            self.writer.space();
            self.writer.write(tokens[1].text, indent);
            cte_start = 2;
        }

        let cte_tokens = &tokens[cte_start..main_select];
        let segments = split_top_level_commas(cte_tokens, 0);
        if segments.is_empty() {
            self.writer.ensure_newline();
            self.format_statement(&tokens[main_select..], indent);
            return;
        }

        for (segment_index, (segment_start, segment_end)) in segments.iter().enumerate() {
            let segment = &cte_tokens[*segment_start..*segment_end];
            if segment_index == 0 {
                if !segment.is_empty() {
                    self.writer.space();
                    self.write_expr(segment, indent);
                }
            } else {
                self.writer.ensure_newline();
                self.write_expr(segment, indent);
            }
            if segment_index + 1 < segments.len() {
                self.writer.write(",", indent);
                self.writer.ensure_newline();
            }
        }
        self.writer.ensure_newline();
        self.format_statement(&tokens[main_select..], indent);
    }

    /// SELECT の本体を節ごとに整形する。
    fn format_select_core(&mut self, tokens: &[Token<'_>], indent: usize) {
        if !tokens
            .first()
            .is_some_and(|token| token.is_keyword("SELECT"))
        {
            self.format_generic_statement(tokens, indent);
            return;
        }

        let clauses = find_clauses(tokens);
        for (index, (start, kind)) in clauses.iter().enumerate() {
            let end = clauses
                .get(index + 1)
                .map(|(next, _)| *next)
                .unwrap_or(tokens.len());
            let clause = &tokens[*start..end];
            match kind {
                ClauseKind::Select => self.write_select_clause(clause, indent),
                ClauseKind::From => self.write_from_clause(clause, indent),
                ClauseKind::Where | ClauseKind::Having | ClauseKind::Qualify => {
                    self.write_keyword_expression_clause(clause, indent);
                }
                ClauseKind::GroupBy | ClauseKind::OrderBy | ClauseKind::Window => {
                    self.write_list_clause(clause, indent)
                }
                ClauseKind::Limit | ClauseKind::Offset | ClauseKind::Fetch | ClauseKind::For => {
                    self.write_keyword_expression_clause(clause, indent)
                }
            }
            if index + 1 < clauses.len() {
                self.writer.ensure_newline();
            }
        }
    }

    /// SELECT の選択リストを整形する。
    fn write_select_clause(&mut self, tokens: &[Token<'_>], indent: usize) {
        if let Some(flat) = render_flat(tokens)
            && self.fits_flat(&flat, indent)
        {
            self.writer.write(&flat, indent);
            return;
        }

        let header_end = if tokens
            .get(1)
            .is_some_and(|token| token.is_word() && token.is_any_keyword(&["DISTINCT", "ALL"]))
        {
            2
        } else {
            1
        };
        let header = render_flat(&tokens[..header_end])
            .expect("the header contains no comments or newlines");
        self.writer.write(&header, indent);
        if header_end >= tokens.len() {
            return;
        }
        self.writer.ensure_newline();

        let list = &tokens[header_end..];
        let items = split_top_level_commas(list, 0);
        for (item_index, (item_start, item_end)) in items.iter().enumerate() {
            let item = &list[*item_start..*item_end];
            if !item.is_empty() {
                self.write_expr_item(item, indent + 1);
            }
            if item_index + 1 < items.len() {
                self.writer.write(",", indent + 1);
                self.writer.ensure_newline();
            }
        }
    }

    /// FROM と JOIN を整形する。
    fn write_from_clause(&mut self, tokens: &[Token<'_>], indent: usize) {
        let chunks = split_from_chunks(tokens, 1);
        if chunks.len() <= 1 {
            if let Some(flat) = render_flat(tokens)
                && self.fits_flat(&flat, indent)
            {
                self.writer.write(&flat, indent);
                return;
            }
            self.writer.write(tokens[0].text, indent);
            let rest = &tokens[1..];
            if !rest.is_empty() {
                self.writer.space();
                self.write_expr_item(rest, indent);
            }
            return;
        }

        self.writer.write(tokens[0].text, indent);
        for (chunk_index, (chunk_start, chunk_end)) in chunks.iter().enumerate() {
            let chunk = &tokens[*chunk_start..*chunk_end];
            if chunk_index == 0 {
                if !chunk.is_empty() {
                    self.writer.space();
                    self.write_expr_item(chunk, indent);
                }
            } else {
                self.writer.ensure_newline();
                self.write_expr_item(chunk, indent);
            }
        }
    }

    /// GROUP BY、ORDER BY、WINDOW の項目を整形する。
    fn write_list_clause(&mut self, tokens: &[Token<'_>], indent: usize) {
        if let Some(flat) = render_flat(tokens)
            && self.fits_flat(&flat, indent)
        {
            self.writer.write(&flat, indent);
            return;
        }

        let header_end = if tokens
            .get(1)
            .is_some_and(|token| token.is_word() && token.is_keyword("BY"))
        {
            2
        } else {
            1
        };
        let header = render_flat(&tokens[..header_end])
            .expect("the header contains no comments or newlines");
        self.writer.write(&header, indent);
        if header_end >= tokens.len() {
            return;
        }
        self.writer.ensure_newline();

        let list = &tokens[header_end..];
        let items = split_top_level_commas(list, 0);
        for (item_index, (item_start, item_end)) in items.iter().enumerate() {
            let item = &list[*item_start..*item_end];
            if !item.is_empty() {
                self.write_expr_item(item, indent + 1);
            }
            if item_index + 1 < items.len() {
                self.writer.write(",", indent + 1);
                self.writer.ensure_newline();
            }
        }
    }

    /// WHERE、HAVING、LIMIT などのキーワードと式を整形する。
    fn write_keyword_expression_clause(&mut self, tokens: &[Token<'_>], indent: usize) {
        if let Some(flat) = render_flat(tokens)
            && self.fits_flat(&flat, indent)
        {
            self.writer.write(&flat, indent);
            return;
        }

        self.writer.write(tokens[0].text, indent);
        let rest = &tokens[1..];
        if !rest.is_empty() {
            self.writer.space();
            self.write_expr(rest, indent);
        }
    }

    /// SELECT や WITH 以外の文を整形する。
    ///
    /// 深さ 0 の SELECT があれば、その前までを 1 行にして SELECT 以降を SELECT として
    /// 整形する。CREATE VIEW と INSERT ... SELECT を扱うためである。
    fn format_generic_statement(&mut self, tokens: &[Token<'_>], indent: usize) {
        if let Some(select_index) = find_top_level_keyword(tokens, 0, "SELECT") {
            let prefix = &tokens[..select_index];
            if !prefix.is_empty() {
                self.write_expr_item(prefix, indent);
                self.writer.ensure_newline();
            }
            self.format_statement(&tokens[select_index..], indent);
        } else {
            self.write_expr_item(tokens, indent);
        }
    }

    /// 1 つの式を、収まれば 1 行で、収まらなければ構造に従って整形する。
    fn write_expr_item(&mut self, tokens: &[Token<'_>], indent: usize) {
        if tokens.is_empty() {
            return;
        }
        if let Some(flat) = render_flat(tokens)
            && self.fits_flat(&flat, indent)
        {
            self.writer.write(&flat, indent);
            return;
        }
        self.write_expr(tokens, indent);
    }

    /// 1 つの式を整形する。
    ///
    /// `base_indent` はこの式が始まる行のインデントである。行の途中から始まる場合は、
    /// その行の先頭のインデントを渡す。改行したときの継続行は `base_indent + 1` に
    /// 揃える。
    fn write_expr<'text>(&mut self, tokens: &[Token<'text>], base_indent: usize) {
        let mut index = 0;
        let mut previous: Option<Prev<'text>> = None;
        let mut line_indent = base_indent;
        let continuation_indent = base_indent + 1;
        let mut between_pending = false;
        let mut wrote_content = false;

        while index < tokens.len() {
            let token = tokens[index];

            if token.is_comment() {
                if token.is_line_comment() {
                    let standalone = self.writer.is_line_start() || token.preceded_by_newline;
                    if !self.writer.is_line_start() {
                        if standalone {
                            self.writer.ensure_newline();
                        } else {
                            self.writer.space();
                        }
                    }
                    self.writer.write(token.text, line_indent);
                    self.writer.ensure_newline();
                    if !standalone {
                        line_indent = continuation_indent;
                    }
                } else {
                    let standalone = self.writer.is_line_start() || token.preceded_by_newline;
                    if standalone {
                        if !self.writer.is_line_start() {
                            self.writer.ensure_newline();
                        }
                    } else {
                        self.writer.space();
                    }
                    self.writer.write(token.text, line_indent);
                    if token.followed_by_newline {
                        self.writer.ensure_newline();
                        if !standalone {
                            line_indent = continuation_indent;
                        }
                    } else {
                        self.writer.space();
                    }
                }
                wrote_content = true;
                index += 1;
                continue;
            }

            if token.is_open_delimiter()
                && let Some(close_index) = find_matching_delimiter(tokens, index)
            {
                self.write_delimited_group(tokens, index, close_index, line_indent, &mut previous);
                wrote_content = true;
                index = close_index + 1;
                continue;
            }

            if token.is_keyword("CASE")
                && let Some(end_index) = find_case_end(tokens, index)
            {
                self.write_case(tokens, index, end_index, line_indent, &mut previous);
                wrote_content = true;
                index = end_index + 1;
                continue;
            }

            if token.is_word() && token.is_any_keyword(&["AND", "OR"]) {
                let is_between_and = token.is_keyword("AND") && between_pending;
                if is_between_and {
                    between_pending = false;
                } else {
                    if token.is_keyword("OR") {
                        between_pending = false;
                    }
                    if wrote_content || !self.writer.is_line_start() {
                        if !self.writer.is_line_start() {
                            self.writer.ensure_newline();
                        }
                        line_indent = continuation_indent;
                    }
                    self.writer.write(token.text, line_indent);
                    previous = Some(Prev {
                        token,
                        unary: false,
                    });
                    wrote_content = true;
                    index += 1;
                    continue;
                }
            } else if token.is_keyword("BETWEEN") {
                between_pending = true;
            }

            let unary = is_unary_operator(previous, token);
            if let Some(previous_token) = previous
                && space_between(previous_token, token)
            {
                self.writer.space();
            }
            self.writer.write(token.text, line_indent);
            previous = Some(Prev { token, unary });
            wrote_content = true;
            index += 1;
        }
    }

    /// 括弧のまとまりを整形する。
    ///
    /// 中身が SELECT または WITH で始まる丸括弧はサブクエリとして必ず改行し、
    /// それ以外は収まれば 1 行に、収まらなければカンマで項目を分けて改行する。
    fn write_delimited_group<'text>(
        &mut self,
        tokens: &[Token<'text>],
        open_index: usize,
        close_index: usize,
        line_indent: usize,
        previous: &mut Option<Prev<'text>>,
    ) {
        let open = tokens[open_index];
        let close = tokens[close_index];
        let content = &tokens[open_index + 1..close_index];
        let is_subquery = open.kind == SyntaxKind::LParen && starts_with_query(content);

        if !is_subquery
            && let Some(flat) = render_flat(&tokens[open_index..=close_index])
            && self.fits_flat(&flat, line_indent)
        {
            if let Some(previous_token) = *previous
                && space_between(previous_token, open)
            {
                self.writer.space();
            }
            self.writer.write(&flat, line_indent);
            *previous = Some(Prev {
                token: close,
                unary: false,
            });
            return;
        }

        if let Some(previous_token) = *previous
            && space_between(previous_token, open)
        {
            self.writer.space();
        }
        self.writer.write(open.text, line_indent);

        if is_subquery {
            self.writer.ensure_newline();
            self.format_statement(content, line_indent + 1);
            self.writer.ensure_newline();
            self.writer.write(close.text, line_indent);
            *previous = Some(Prev {
                token: close,
                unary: false,
            });
            return;
        }

        if content.is_empty() {
            self.writer.write(close.text, line_indent);
            *previous = Some(Prev {
                token: close,
                unary: false,
            });
            return;
        }

        let items = split_top_level_commas(content, 0);
        if items.len() > 1 {
            for (item_index, (item_start, item_end)) in items.iter().enumerate() {
                self.writer.ensure_newline();
                let item = &content[*item_start..*item_end];
                if !item.is_empty() {
                    self.write_expr_item(item, line_indent + 1);
                }
                if item_index + 1 < items.len() {
                    self.writer.write(",", line_indent + 1);
                }
            }
        } else {
            self.writer.ensure_newline();
            self.write_expr_item(content, line_indent + 1);
        }
        self.writer.ensure_newline();
        self.writer.write(close.text, line_indent);
        *previous = Some(Prev {
            token: close,
            unary: false,
        });
    }

    /// CASE 式を整形する。
    fn write_case<'text>(
        &mut self,
        tokens: &[Token<'text>],
        case_index: usize,
        end_index: usize,
        base_indent: usize,
        previous: &mut Option<Prev<'text>>,
    ) {
        let case_token = tokens[case_index];
        if let Some(previous_token) = *previous
            && space_between(previous_token, case_token)
        {
            self.writer.space();
        }
        self.writer.write(case_token.text, base_indent);

        let body = &tokens[case_index + 1..end_index];
        let (operand, clauses) = split_case_body(body);

        if clauses.is_empty() {
            if !body.is_empty() {
                self.writer.space();
                self.write_expr_item(body, base_indent);
            }
            self.writer.space();
            self.writer.write(tokens[end_index].text, base_indent);
        } else {
            if !operand.is_empty() {
                self.writer.space();
                self.write_expr_item(operand, base_indent);
            }
            for (clause_start, clause_end) in clauses {
                let clause = &body[clause_start..clause_end];
                self.writer.ensure_newline();
                self.write_expr_item(clause, base_indent + 1);
            }
            self.writer.ensure_newline();
            self.writer.write(tokens[end_index].text, base_indent);
        }

        *previous = Some(Prev {
            token: tokens[end_index],
            unary: false,
        });
    }

    /// 1 行に収まるかどうかを返す。
    fn fits_flat(&self, flat: &str, indent: usize) -> bool {
        if self.options.max_width == 0 {
            return true;
        }
        let start = if self.writer.is_line_start() {
            indent.saturating_mul(self.options.indent_width)
        } else {
            self.writer.column()
        };
        start.saturating_add(flat.chars().count()) <= self.options.max_width
    }
}

/// すでに書いたトークンと、それが単項演算子かどうか。
#[derive(Clone, Copy)]
struct Prev<'a> {
    /// 直前のトークン。
    token: Token<'a>,
    /// 単項演算子として書いたかどうか。
    unary: bool,
}

/// 文の節。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClauseKind {
    /// SELECT。
    Select,
    /// FROM。
    From,
    /// WHERE。
    Where,
    /// GROUP BY。
    GroupBy,
    /// HAVING。
    Having,
    /// QUALIFY。
    Qualify,
    /// WINDOW。
    Window,
    /// ORDER BY。
    OrderBy,
    /// LIMIT。
    Limit,
    /// OFFSET。
    Offset,
    /// FETCH。
    Fetch,
    /// FOR。
    For,
}

/// 文の先頭から深さ 0 のセミコロンまでを切り出す。
fn find_statement_end(tokens: &[Token<'_>], start: usize) -> usize {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate().skip(start) {
        if token.is_open_delimiter() {
            depth += 1;
        } else if token.is_close_delimiter() {
            depth = depth.saturating_sub(1);
        } else if token.kind == SyntaxKind::Semicolon && depth == 0 {
            return index + 1;
        }
    }
    tokens.len()
}

/// 深さ 0 の集まり演算子の位置を返す。
fn find_set_operators(tokens: &[Token<'_>]) -> Vec<usize> {
    let mut operators = Vec::new();
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate() {
        if depth == 0 && token.is_word() && token.is_any_keyword(&["UNION", "INTERSECT", "EXCEPT"])
        {
            operators.push(index);
        }
        if token.is_open_delimiter() {
            depth += 1;
        } else if token.is_close_delimiter() {
            depth = depth.saturating_sub(1);
        }
    }
    operators
}

/// 深さ 0 の節の開始位置を返す。
fn find_clauses(tokens: &[Token<'_>]) -> Vec<(usize, ClauseKind)> {
    let mut clauses = Vec::new();
    clauses.push((0, ClauseKind::Select));
    let mut depth = 0usize;
    for index in 1..tokens.len() {
        if depth == 0
            && let Some(kind) = clause_kind_at(tokens, index)
        {
            clauses.push((index, kind));
        }
        let token = tokens[index];
        if token.is_open_delimiter() {
            depth += 1;
        } else if token.is_close_delimiter() {
            depth = depth.saturating_sub(1);
        }
    }
    clauses
}

/// 指定した位置が節のキーワードかどうかを返す。
fn clause_kind_at(tokens: &[Token<'_>], index: usize) -> Option<ClauseKind> {
    let token = tokens[index];
    if !token.is_word() {
        return None;
    }
    if token.is_keyword("FROM") {
        return Some(ClauseKind::From);
    }
    if token.is_keyword("WHERE") {
        return Some(ClauseKind::Where);
    }
    if token.is_keyword("HAVING") {
        return Some(ClauseKind::Having);
    }
    if token.is_keyword("QUALIFY") {
        return Some(ClauseKind::Qualify);
    }
    if token.is_keyword("WINDOW") {
        return Some(ClauseKind::Window);
    }
    if token.is_keyword("LIMIT") {
        return Some(ClauseKind::Limit);
    }
    if token.is_keyword("OFFSET") {
        return Some(ClauseKind::Offset);
    }
    if token.is_keyword("FETCH") {
        return Some(ClauseKind::Fetch);
    }
    if token.is_keyword("FOR") {
        return Some(ClauseKind::For);
    }
    if token.is_keyword("GROUP")
        && next_non_comment(tokens, index).is_some_and(|next| next.1.is_keyword("BY"))
    {
        return Some(ClauseKind::GroupBy);
    }
    if token.is_keyword("ORDER")
        && next_non_comment(tokens, index).is_some_and(|next| next.1.is_keyword("BY"))
    {
        return Some(ClauseKind::OrderBy);
    }
    None
}

/// 指定した位置以降で、深さ 0 のキーワードを探す。
fn find_top_level_keyword(tokens: &[Token<'_>], start: usize, keyword: &str) -> Option<usize> {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate().skip(start) {
        if depth == 0 && token.is_keyword(keyword) {
            return Some(index);
        }
        if token.is_open_delimiter() {
            depth += 1;
        } else if token.is_close_delimiter() {
            depth = depth.saturating_sub(1);
        }
    }
    None
}

/// コメントを除いた次のトークンと、その位置を返す。
fn next_non_comment<'text>(tokens: &[Token<'text>], index: usize) -> Option<(usize, Token<'text>)> {
    let mut current = index + 1;
    while current < tokens.len() {
        if !tokens[current].is_comment() {
            return Some((current, tokens[current]));
        }
        current += 1;
    }
    None
}

/// 深さ 0 のカンマで区切った範囲を返す。
///
/// 先頭と末尾の空の範囲も含める。呼び出し側は空の項目を飛ばしてよい。
fn split_top_level_commas(tokens: &[Token<'_>], start: usize) -> Vec<(usize, usize)> {
    if start >= tokens.len() {
        return Vec::new();
    }
    let mut ranges = Vec::new();
    let mut item_start = start;
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate().skip(start) {
        let token = *token;
        if token.is_open_delimiter() {
            depth += 1;
        } else if token.is_close_delimiter() {
            depth = depth.saturating_sub(1);
        } else if token.kind == SyntaxKind::Comma && depth == 0 {
            ranges.push((item_start, index));
            item_start = index + 1;
        }
    }
    ranges.push((item_start, tokens.len()));
    ranges
}

/// FROM の後ろをテーブルと JOIN に分ける。
///
/// テーブルのカンマは分けない。JOIN の修飾語を含む位置を JOIN の先頭とする。
fn split_from_chunks(tokens: &[Token<'_>], start: usize) -> Vec<(usize, usize)> {
    if start >= tokens.len() {
        return Vec::new();
    }
    let mut chunks = Vec::new();
    let mut chunk_start = start;
    let mut depth = 0usize;
    let mut index = start;
    while index < tokens.len() {
        if depth == 0
            && index > start
            && let Some(join_index) = join_keyword_index(tokens, index)
        {
            chunks.push((chunk_start, index));
            chunk_start = index;
            // JOIN の修飾語から JOIN までを読み飛ばし、JOIN 自身を次の JOIN の
            // 先頭として数えないようにする。
            index = join_index + 1;
            continue;
        }
        let token = tokens[index];
        if token.is_open_delimiter() {
            depth += 1;
        } else if token.is_close_delimiter() {
            depth = depth.saturating_sub(1);
        }
        index += 1;
    }
    chunks.push((chunk_start, tokens.len()));
    chunks
}

/// JOIN の修飾語。
const JOIN_MODIFIERS: &[&str] = &[
    "LEFT",
    "RIGHT",
    "FULL",
    "INNER",
    "OUTER",
    "CROSS",
    "NATURAL",
    "SEMI",
    "ANTI",
    "ASOF",
    "POSITIONAL",
    "ANY",
    "ALL",
    "GLOBAL",
    "LOCAL",
];

/// 指定した位置から始まる JOIN の JOIN キーワードの位置を返す。
fn join_keyword_index(tokens: &[Token<'_>], index: usize) -> Option<usize> {
    let token = tokens[index];
    if !token.is_word() {
        return None;
    }
    if token.is_keyword("JOIN") {
        return Some(index);
    }
    if !token.is_any_keyword(JOIN_MODIFIERS) {
        return None;
    }
    let mut current = index + 1;
    loop {
        while current < tokens.len() && tokens[current].is_comment() {
            current += 1;
        }
        let next = tokens.get(current)?;
        if next.is_keyword("JOIN") {
            return Some(current);
        }
        if next.is_word() && next.is_any_keyword(JOIN_MODIFIERS) {
            current += 1;
            continue;
        }
        return None;
    }
}

/// 対応する閉じ括弧の位置を返す。
fn find_matching_delimiter(tokens: &[Token<'_>], open_index: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate().skip(open_index) {
        if token.is_open_delimiter() {
            depth += 1;
        } else if token.is_close_delimiter() {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Some(index);
            }
        }
    }
    None
}

/// 中身がクエリで始まるかどうかを返す。
fn starts_with_query(tokens: &[Token<'_>]) -> bool {
    for token in tokens {
        if token.is_comment() {
            continue;
        }
        return token.is_any_keyword(&["SELECT", "WITH"]);
    }
    false
}

/// CASE に対応する END の位置を返す。
fn find_case_end(tokens: &[Token<'_>], case_index: usize) -> Option<usize> {
    let mut depth = 1usize;
    for (index, token) in tokens.iter().enumerate().skip(case_index + 1) {
        if token.is_keyword("CASE") {
            depth += 1;
        } else if token.is_keyword("END") {
            depth -= 1;
            if depth == 0 {
                return Some(index);
            }
        }
    }
    None
}

/// CASE の中身をオペランドと WHEN/ELSE の節に分ける。
///
/// 返す範囲は `body` の先頭からの相対位置である。
fn split_case_body<'a, 'text>(
    body: &'a [Token<'text>],
) -> (&'a [Token<'text>], Vec<(usize, usize)>) {
    let mut nested_case = 0usize;
    let mut delimiters: Vec<usize> = Vec::new();
    for (index, token) in body.iter().enumerate() {
        if !token.is_word() {
            continue;
        }
        if token.is_keyword("CASE") {
            nested_case += 1;
        } else if token.is_keyword("END") {
            nested_case = nested_case.saturating_sub(1);
        } else if nested_case == 0 && token.is_any_keyword(&["WHEN", "ELSE"]) {
            delimiters.push(index);
        }
    }
    let first_delimiter = delimiters.first().copied().unwrap_or(body.len());
    let operand = &body[..first_delimiter];
    let mut clauses = Vec::new();
    for (position, start) in delimiters.iter().enumerate() {
        let end = delimiters.get(position + 1).copied().unwrap_or(body.len());
        clauses.push((*start, end));
    }
    (operand, clauses)
}

/// 1 行に収まる形にした文字列を返す。
///
/// コメント、改行を含むトークン、CASE、サブクエリを含む場合は `None` を返す。
/// これらは 1 行にまとめず、構造に従って改行する。
fn render_flat<'text>(tokens: &[Token<'text>]) -> Option<String> {
    if tokens.is_empty() {
        return Some(String::new());
    }
    for token in tokens {
        if token.is_comment() || token.text.contains('\n') || token.text.contains('\r') {
            return None;
        }
        if token.is_keyword("CASE") {
            return None;
        }
    }
    if contains_subquery(tokens) {
        return None;
    }

    let mut out = String::new();
    let mut previous: Option<Prev<'text>> = None;
    for token in tokens {
        let unary = is_unary_operator(previous, *token);
        if let Some(previous_token) = previous
            && space_between(previous_token, *token)
        {
            out.push(' ');
        }
        out.push_str(token.text);
        previous = Some(Prev {
            token: *token,
            unary,
        });
    }
    Some(out)
}

/// サブクエリの丸括弧を含むかどうかを返す。
fn contains_subquery(tokens: &[Token<'_>]) -> bool {
    for (index, token) in tokens.iter().enumerate() {
        if token.kind != SyntaxKind::LParen {
            continue;
        }
        let mut current = index + 1;
        while current < tokens.len() && tokens[current].is_comment() {
            current += 1;
        }
        if tokens
            .get(current)
            .is_some_and(|token| token.is_any_keyword(&["SELECT", "WITH"]))
        {
            return true;
        }
    }
    false
}

/// 単項演算子かどうかを返す。
///
/// `+`、`-`、`~`、`!` のうち、直前が値でないものを単項演算子とする。
fn is_unary_operator(previous: Option<Prev<'_>>, current: Token<'_>) -> bool {
    if !current.is_operator() || !matches!(current.text, "+" | "-" | "~" | "!") {
        return false;
    }
    let Some(previous) = previous else {
        return true;
    };
    if previous.token.is_operator()
        || previous.token.is_open_delimiter()
        || previous.token.kind == SyntaxKind::Comma
        || previous.token.kind == SyntaxKind::Semicolon
    {
        return true;
    }
    if previous.token.is_word() {
        return previous.token.is_any_keyword(OPERAND_EXPECTING_KEYWORDS);
    }
    false
}

/// 前のトークンと今のトークンの間に空白を置くかどうかを返す。
fn space_between(previous: Prev<'_>, current: Token<'_>) -> bool {
    let previous_token = previous.token;

    // 単項演算子の後ろに空白を置かない規則や、前後の空白を詰める演算子の規則で、
    // 直前の演算子とくっついて別の演算子やコメントになる場合は空白を置く。
    // `- -1` が `--1` の行コメントに、`->` と `>` が `->>` になるのを防ぐ。
    if previous_token.is_operator()
        && current.is_operator()
        && operator_pair_needs_space(previous_token.text, current.text)
    {
        return true;
    }
    // 数値と `.` の間の空白を詰めると、`1 . 5` が `1.5` という 1 つの数値に
    // 変わる。`.` が数値の一部にならないよう、数値の隣では空白を残す。
    if (current.kind == SyntaxKind::Dot && previous_token.kind == SyntaxKind::Number)
        || (previous_token.kind == SyntaxKind::Dot && current.kind == SyntaxKind::Number)
    {
        return true;
    }
    if previous.unary {
        return false;
    }

    if current.kind == SyntaxKind::Other || previous_token.kind == SyntaxKind::Other {
        return !previous_token.is_adjacent_to(current);
    }
    if matches!(
        current.kind,
        SyntaxKind::Comma
            | SyntaxKind::Semicolon
            | SyntaxKind::RParen
            | SyntaxKind::RBracket
            | SyntaxKind::RBrace
            | SyntaxKind::Dot
    ) {
        return false;
    }
    if previous_token.kind == SyntaxKind::Dot {
        return false;
    }
    if current.is_operator() && is_tight_operator(current.text) {
        return false;
    }
    if previous_token.is_operator() && is_tight_operator(previous_token.text) {
        return false;
    }
    if current.is_operator() && current.text == ":" {
        return false;
    }
    if previous_token.is_open_delimiter() {
        return false;
    }
    if current.kind == SyntaxKind::LParen {
        return space_before_paren(previous_token);
    }
    if current.kind == SyntaxKind::LBracket {
        return space_before_bracket(previous_token);
    }
    if current.kind == SyntaxKind::LBrace {
        return !matches!(
            previous_token.kind,
            SyntaxKind::LParen | SyntaxKind::LBracket | SyntaxKind::LBrace
        );
    }
    if current.is_operator() {
        return true;
    }
    if previous_token.is_operator() {
        return true;
    }
    if previous_token.kind == SyntaxKind::Comma {
        return true;
    }
    if previous_token.is_close_delimiter() {
        return true;
    }
    if previous_token.is_word()
        && current.kind == SyntaxKind::StringLiteral
        && previous_token.is_adjacent_to(current)
        && is_prefix_string_word(previous_token.text)
    {
        return false;
    }
    true
}

/// `(` の前に空白を置くかどうかを返す。
fn space_before_paren(previous: Token<'_>) -> bool {
    if previous.is_word() {
        return keyword_requires_space_before_paren(previous.text);
    }
    if previous.kind == SyntaxKind::QuotedIdentifier {
        return false;
    }
    true
}

/// `[` の前に空白を置くかどうかを返す。
fn space_before_bracket(previous: Token<'_>) -> bool {
    if previous.is_word() {
        return keyword_requires_space_before_paren(previous.text);
    }
    if previous.kind == SyntaxKind::QuotedIdentifier {
        return false;
    }
    if previous.is_atom() || previous.is_close_delimiter() {
        return false;
    }
    true
}

/// 前後の空白を詰める演算子かどうかを返す。
fn is_tight_operator(operator: &str) -> bool {
    matches!(operator, "::" | "->" | "->>" | "#>" | "#>>")
}

/// 2 つの演算子を空白なしで並べると別のトークンになるかどうかを返す。
fn operator_pair_needs_space(previous: &str, current: &str) -> bool {
    let Some(first) = current.as_bytes().first().copied() else {
        return false;
    };
    match previous {
        "-" => first == b'-' || first == b'>',
        ":" => first == b':',
        "~" => first == b'*',
        "!" => first == b'=' || first == b'~',
        "->" | "#>" => first == b'>',
        _ => false,
    }
}

/// 文字列の前の 1 文字が前置詞かどうかを返す。
///
/// `E'...'` や `X'...'` のように、識別子の直後に書く文字列リテラルを分けないために使う。
fn is_prefix_string_word(word: &str) -> bool {
    word.len() == 1
        && matches!(
            word.as_bytes()[0],
            b'e' | b'E' | b'x' | b'X' | b'b' | b'B' | b'n' | b'N'
        )
}

/// `(` の前に空白を置く必要があるキーワードかどうかを返す。
fn keyword_requires_space_before_paren(word: &str) -> bool {
    const KEYWORDS: &[&str] = &[
        "SELECT",
        "FROM",
        "WHERE",
        "AND",
        "OR",
        "NOT",
        "IN",
        "EXISTS",
        "ON",
        "USING",
        "VALUES",
        "OVER",
        "FILTER",
        "HAVING",
        "QUALIFY",
        "WHEN",
        "THEN",
        "ELSE",
        "CASE",
        "AS",
        "BY",
        "DISTINCT",
        "ALL",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "LIMIT",
        "OFFSET",
        "SET",
        "RETURNING",
        "WINDOW",
        "PARTITION",
        "RANGE",
        "ROWS",
        "GROUPS",
        "EXCLUDE",
        "FETCH",
        "FOR",
        "IS",
        "BETWEEN",
        "LIKE",
        "ILIKE",
        "JOIN",
        "LATERAL",
        "WITH",
        "RECURSIVE",
        "GROUP",
        "ORDER",
    ];
    KEYWORDS
        .iter()
        .any(|keyword| word.eq_ignore_ascii_case(keyword))
}

/// 単項演算子ではない値が来ることを期待するキーワード。
const OPERAND_EXPECTING_KEYWORDS: &[&str] = &[
    "SELECT",
    "WHERE",
    "AND",
    "OR",
    "NOT",
    "WHEN",
    "THEN",
    "ELSE",
    "CASE",
    "HAVING",
    "ON",
    "BY",
    "AS",
    "DISTINCT",
    "ALL",
    "LIMIT",
    "OFFSET",
    "IN",
    "BETWEEN",
    "LIKE",
    "ILIKE",
    "IS",
    "VALUES",
    "SET",
    "RETURNING",
    "FILTER",
    "OVER",
    "PARTITION",
    "RANGE",
    "ROWS",
    "GROUPS",
    "EXCLUDE",
    "FETCH",
    "FOR",
    "FROM",
    "JOIN",
    "USING",
    "UNION",
    "INTERSECT",
    "EXCEPT",
    "WITH",
    "RECURSIVE",
    "INSERT",
    "INTO",
    "UPDATE",
    "DELETE",
    "CREATE",
    "REPLACE",
    "VIEW",
    "PRAGMA",
    "LOAD",
    "INSTALL",
    "COPY",
    "MERGE",
    "DO",
    "MATCHED",
];

/// 出力先。
struct Writer {
    /// 出力する文字列。
    output: String,
    /// 現在の行が先頭かどうか。
    line_start: bool,
    /// 現在の列。文字単位で数える。
    column: usize,
    /// インデント 1 段分の空白の数。
    indent_width: usize,
}

impl Writer {
    /// 出力先を作る。
    fn new(indent_width: usize) -> Self {
        Self {
            output: String::new(),
            line_start: true,
            column: 0,
            indent_width,
        }
    }

    /// 文字列を書く。
    ///
    /// 行頭なら `indent` 段分の空白を先に書く。文字列に改行が含まれる場合は、
    /// その中の改行はそのままにして、最後の改行の後ろの文字数で列を数え直す。
    fn write(&mut self, text: &str, indent: usize) {
        if text.is_empty() {
            return;
        }
        if self.line_start {
            let spaces = indent.saturating_mul(self.indent_width);
            for _ in 0..spaces {
                self.output.push(' ');
            }
            self.column = spaces;
            self.line_start = false;
        }
        self.output.push_str(text);
        if let Some(position) = text.rfind('\n') {
            self.column = text[position + 1..].chars().count();
            self.line_start = text.ends_with('\n');
        } else {
            self.column += text.chars().count();
        }
    }

    /// 空白を書く。行頭や既に空白がある場合は何もしない。
    fn space(&mut self) {
        if self.line_start || self.output.ends_with(' ') || self.output.ends_with('\n') {
            return;
        }
        self.output.push(' ');
        self.column += 1;
    }

    /// 行末まで進める。末尾の空白は消す。
    fn ensure_newline(&mut self) {
        while self.output.ends_with(' ') || self.output.ends_with('\t') {
            self.output.pop();
        }
        if self.output.is_empty() {
            self.line_start = true;
            self.column = 0;
            return;
        }
        if !self.output.ends_with('\n') {
            self.output.push('\n');
        }
        self.line_start = true;
        self.column = 0;
    }

    /// 現在の行が先頭かどうかを返す。
    fn is_line_start(&self) -> bool {
        self.line_start
    }

    /// 現在の列を返す。
    fn column(&self) -> usize {
        self.column
    }

    /// 出力を終える。
    fn finish(self) -> String {
        self.output.trim_end().into()
    }
}
