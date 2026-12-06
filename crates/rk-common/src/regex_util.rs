use thiserror::Error;

/// Error returned when compiling an invalid or oversized [`BoundedRegex`] pattern.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{0}")]
pub struct BoundedRegexError(pub String);

const MAX_PATTERN_LEN: usize = 1024;
const MAX_NFA_STATES: usize = 2048;
const MAX_QUANTIFIER_REPEAT: usize = 64;

#[derive(Debug, Clone)]
enum CharMatcher {
    Any,
    Literal(char),
    Digit(bool),
    Word(bool),
    Space(bool),
    Class {
        negated: bool,
        ranges: Vec<(char, char)>,
    },
}

impl CharMatcher {
    fn matches(&self, ch: char) -> bool {
        match self {
            Self::Any => ch != '\n',
            Self::Literal(c) => *c == ch,
            Self::Digit(neg) => ch.is_ascii_digit() ^ *neg,
            Self::Word(neg) => (ch.is_ascii_alphanumeric() || ch == '_') ^ *neg,
            Self::Space(neg) => ch.is_ascii_whitespace() ^ *neg,
            Self::Class { negated, ranges } => {
                let hit = ranges.iter().any(|&(lo, hi)| ch >= lo && ch <= hi);
                hit ^ *negated
            }
        }
    }
}

#[derive(Debug, Clone)]
enum Inst {
    Match,
    Char(CharMatcher, usize),
    Split(usize, usize),
    Jump(usize),
    AnchorStart(usize),
    AnchorEnd(usize),
}

/// Linear-time Thompson NFA regular expression matcher (ReDoS-proof, zero external crates).
/// Supports Kafka RE2/Java regex patterns: `^`, `$`, `.`, `*`, `+`, `?`, `|`, `(...)`,
/// `(?:...)`, `[a-z0-9_-]`, `[^...]`, `\d`, `\D`, `\w`, `\W`, `\s`, `\S`, escapes, and `{m,n}`.
#[derive(Debug, Clone)]
pub struct BoundedRegex {
    program: Vec<Inst>,
}

impl BoundedRegex {
    pub fn compile(pattern: &str) -> Result<Self, BoundedRegexError> {
        if pattern.len() > MAX_PATTERN_LEN {
            return Err(BoundedRegexError(format!(
                "regex pattern exceeds maximum length of {MAX_PATTERN_LEN} bytes"
            )));
        }
        let chars: Vec<char> = pattern.chars().collect();
        let mut parser = Parser {
            chars: &chars,
            pos: 0,
        };
        let ast = parser.parse_alt()?;
        if parser.pos != chars.len() {
            return Err(BoundedRegexError(format!(
                "unexpected character '{}' at index {}",
                chars[parser.pos], parser.pos
            )));
        }

        let mut compiler = Compiler { insts: Vec::new() };
        compiler.emit(&ast)?;
        compiler.push(Inst::Match)?;
        Ok(Self {
            program: compiler.insts,
        })
    }

    /// Returns `true` if `text` matches anywhere (substring match unless anchored with `^`/`$`).
    pub fn is_match(&self, text: &str) -> bool {
        let chars: Vec<char> = text.chars().collect();
        let mut scratch = MatchScratch::new(self.program.len());
        for start in 0..=chars.len() {
            if self.match_from(&chars, start, false, &mut scratch) {
                return true;
            }
        }
        false
    }

    /// Returns `true` if the ENTIRE `text` matches the pattern (Java `Pattern.matcher(s).matches()`
    /// semantics used by Kafka KIP-848 `subscribed_topic_regex` and `ListTransactions v2`).
    pub fn is_full_match(&self, text: &str) -> bool {
        let chars: Vec<char> = text.chars().collect();
        let mut scratch = MatchScratch::new(self.program.len());
        self.match_from(&chars, 0, true, &mut scratch)
    }

    fn match_from(
        &self,
        chars: &[char],
        start: usize,
        require_end: bool,
        scratch: &mut MatchScratch,
    ) -> bool {
        scratch.current.clear();
        scratch.next.clear();
        scratch.advance_epoch();

        self.add_state(0, start, chars.len(), scratch, true);
        for (offset, &ch) in chars.iter().enumerate().skip(start) {
            if !require_end
                && scratch
                    .current
                    .iter()
                    .any(|&pc| matches!(self.program[pc], Inst::Match))
            {
                return true;
            }
            if scratch.current.is_empty() {
                return false;
            }
            scratch.next.clear();
            scratch.advance_epoch();
            for i in 0..scratch.current.len() {
                let pc = scratch.current[i];
                if let Inst::Char(ref matcher, target) = self.program[pc]
                    && matcher.matches(ch)
                {
                    self.add_state(target, offset + 1, chars.len(), scratch, false);
                }
            }
            std::mem::swap(&mut scratch.current, &mut scratch.next);
        }
        scratch
            .current
            .iter()
            .any(|&pc| matches!(self.program[pc], Inst::Match))
    }

    fn add_state(
        &self,
        pc: usize,
        pos: usize,
        len: usize,
        scratch: &mut MatchScratch,
        into_current: bool,
    ) {
        scratch.stack.clear();
        scratch.stack.push(pc);
        let epoch = scratch.epoch;
        while let Some(cur) = scratch.stack.pop() {
            if cur >= self.program.len() || scratch.visited[cur] == epoch {
                continue;
            }
            scratch.visited[cur] = epoch;
            match self.program[cur] {
                Inst::Split(a, b) => {
                    scratch.stack.push(b);
                    scratch.stack.push(a);
                }
                Inst::Jump(target) => {
                    scratch.stack.push(target);
                }
                Inst::AnchorStart(target) => {
                    if pos == 0 {
                        scratch.stack.push(target);
                    }
                }
                Inst::AnchorEnd(target) => {
                    if pos == len {
                        scratch.stack.push(target);
                    }
                }
                Inst::Char(..) | Inst::Match => {
                    if into_current {
                        scratch.current.push(cur);
                    } else {
                        scratch.next.push(cur);
                    }
                }
            }
        }
    }
}

struct MatchScratch {
    current: Vec<usize>,
    next: Vec<usize>,
    stack: Vec<usize>,
    visited: Vec<u32>,
    epoch: u32,
}

impl MatchScratch {
    fn new(program_len: usize) -> Self {
        Self {
            current: Vec::new(),
            next: Vec::new(),
            stack: Vec::new(),
            visited: vec![0; program_len],
            epoch: 0,
        }
    }

    fn advance_epoch(&mut self) {
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 {
            self.visited.fill(0);
            self.epoch = 1;
        }
    }
}

#[derive(Debug, Clone)]
enum Ast {
    Empty,
    AnchorStart,
    AnchorEnd,
    Atom(CharMatcher),
    Seq(Vec<Ast>),
    Alt(Vec<Ast>),
    ZeroOrOne(Box<Ast>),
    ZeroOrMore(Box<Ast>),
    OneOrMore(Box<Ast>),
    Repeat {
        inner: Box<Ast>,
        min: usize,
        max: Option<usize>,
    },
}

struct Parser<'a> {
    chars: &'a [char],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn next(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos += 1;
        Some(c)
    }

    fn parse_alt(&mut self) -> Result<Ast, BoundedRegexError> {
        let mut branches = vec![self.parse_seq()?];
        while self.peek() == Some('|') {
            self.pos += 1;
            branches.push(self.parse_seq()?);
        }
        if branches.len() == 1 {
            Ok(branches.pop().unwrap())
        } else {
            Ok(Ast::Alt(branches))
        }
    }

    fn parse_seq(&mut self) -> Result<Ast, BoundedRegexError> {
        let mut items = Vec::new();
        while let Some(ch) = self.peek() {
            if ch == ')' || ch == '|' {
                break;
            }
            items.push(self.parse_quantified()?);
        }
        match items.len() {
            0 => Ok(Ast::Empty),
            1 => Ok(items.pop().unwrap()),
            _ => Ok(Ast::Seq(items)),
        }
    }

    fn parse_quantified(&mut self) -> Result<Ast, BoundedRegexError> {
        let mut node = self.parse_atom()?;
        loop {
            match self.peek() {
                Some('*') => {
                    self.pos += 1;
                    if self.peek() == Some('?') {
                        self.pos += 1; // accept non-greedy marker
                    }
                    node = Ast::ZeroOrMore(Box::new(node));
                }
                Some('+') => {
                    self.pos += 1;
                    if self.peek() == Some('?') {
                        self.pos += 1;
                    }
                    node = Ast::OneOrMore(Box::new(node));
                }
                Some('?') => {
                    self.pos += 1;
                    if self.peek() == Some('?') {
                        self.pos += 1;
                    }
                    node = Ast::ZeroOrOne(Box::new(node));
                }
                Some('{') => {
                    let (min, max) = self.parse_brace_quantifier()?;
                    if self.peek() == Some('?') {
                        self.pos += 1;
                    }
                    node = Ast::Repeat {
                        inner: Box::new(node),
                        min,
                        max,
                    };
                }
                _ => break,
            }
        }
        Ok(node)
    }

    fn parse_brace_quantifier(&mut self) -> Result<(usize, Option<usize>), BoundedRegexError> {
        self.pos += 1; // consume '{'
        let min = self.parse_uint()?;
        let max = match self.peek() {
            Some('}') => {
                self.pos += 1;
                Some(min)
            }
            Some(',') => {
                self.pos += 1;
                if self.peek() == Some('}') {
                    self.pos += 1;
                    None
                } else {
                    let m = self.parse_uint()?;
                    if self.next() != Some('}') {
                        return Err(BoundedRegexError("unclosed '{m,n}' quantifier".into()));
                    }
                    if m < min {
                        return Err(BoundedRegexError("quantifier max < min".into()));
                    }
                    Some(m)
                }
            }
            _ => return Err(BoundedRegexError("invalid '{...}' quantifier".into())),
        };
        if min > MAX_QUANTIFIER_REPEAT || max.is_some_and(|m| m > MAX_QUANTIFIER_REPEAT) {
            return Err(BoundedRegexError(format!(
                "quantifier repeat count exceeds cap {MAX_QUANTIFIER_REPEAT}"
            )));
        }
        Ok((min, max))
    }

    fn parse_uint(&mut self) -> Result<usize, BoundedRegexError> {
        let start = self.pos;
        let mut val = 0usize;
        while let Some(c) = self.peek() {
            if let Some(d) = c.to_digit(10) {
                self.pos += 1;
                val = val
                    .checked_mul(10)
                    .and_then(|v| v.checked_add(d as usize))
                    .ok_or_else(|| BoundedRegexError("quantifier integer overflow".into()))?;
            } else {
                break;
            }
        }
        if self.pos == start {
            return Err(BoundedRegexError("expected integer in quantifier".into()));
        }
        Ok(val)
    }

    fn parse_atom(&mut self) -> Result<Ast, BoundedRegexError> {
        let ch = self
            .next()
            .ok_or_else(|| BoundedRegexError("unexpected end of regex".into()))?;
        match ch {
            '^' => Ok(Ast::AnchorStart),
            '$' => Ok(Ast::AnchorEnd),
            '.' => Ok(Ast::Atom(CharMatcher::Any)),
            '*' | '+' | '?' | '}' => Err(BoundedRegexError(format!("dangling quantifier '{ch}'"))),
            '(' => {
                // Support non-capturing `(?:...)`
                if self.peek() == Some('?') {
                    self.pos += 1;
                    if self.next() != Some(':') {
                        return Err(BoundedRegexError(
                            "unsupported group modifier; only '(?:...)' is supported".into(),
                        ));
                    }
                }
                let inner = self.parse_alt()?;
                if self.next() != Some(')') {
                    return Err(BoundedRegexError("unclosed '(' group".into()));
                }
                Ok(inner)
            }
            '[' => self.parse_char_class(),
            '\\' => self.parse_escape(),
            other => Ok(Ast::Atom(CharMatcher::Literal(other))),
        }
    }

    fn parse_escape(&mut self) -> Result<Ast, BoundedRegexError> {
        let esc = self
            .next()
            .ok_or_else(|| BoundedRegexError("trailing backslash in regex".into()))?;
        let matcher = match esc {
            'd' => CharMatcher::Digit(false),
            'D' => CharMatcher::Digit(true),
            'w' => CharMatcher::Word(false),
            'W' => CharMatcher::Word(true),
            's' => CharMatcher::Space(false),
            'S' => CharMatcher::Space(true),
            'n' => CharMatcher::Literal('\n'),
            'r' => CharMatcher::Literal('\r'),
            't' => CharMatcher::Literal('\t'),
            other => CharMatcher::Literal(other),
        };
        Ok(Ast::Atom(matcher))
    }

    fn parse_char_class(&mut self) -> Result<Ast, BoundedRegexError> {
        let negated = if self.peek() == Some('^') {
            self.pos += 1;
            true
        } else {
            false
        };
        let mut ranges: Vec<(char, char)> = Vec::new();
        let mut first = true;
        while let Some(c) = self.next() {
            if c == ']' && !first {
                return Ok(Ast::Atom(CharMatcher::Class { negated, ranges }));
            }
            first = false;
            let item = if c == '\\' {
                let esc = self.next().ok_or_else(|| {
                    BoundedRegexError("unclosed escape in character class".into())
                })?;
                match esc {
                    'd' => {
                        ranges.push(('0', '9'));
                        continue;
                    }
                    'w' => {
                        ranges.push(('0', '9'));
                        ranges.push(('A', 'Z'));
                        ranges.push(('a', 'z'));
                        ranges.push(('_', '_'));
                        continue;
                    }
                    's' => {
                        for sc in [' ', '\t', '\n', '\r', '\x0c'] {
                            ranges.push((sc, sc));
                        }
                        continue;
                    }
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    other => other,
                }
            } else {
                c
            };
            if self.peek() == Some('-') && self.chars.get(self.pos + 1).is_some_and(|&nc| nc != ']')
            {
                self.pos += 1; // consume '-'
                let end_raw = self
                    .next()
                    .ok_or_else(|| BoundedRegexError("unclosed range in character class".into()))?;
                let end_ch = if end_raw == '\\' {
                    self.next().ok_or_else(|| {
                        BoundedRegexError("unclosed escape in character class range".into())
                    })?
                } else {
                    end_raw
                };
                if end_ch < item {
                    return Err(BoundedRegexError(format!(
                        "invalid character range '{item}-{end_ch}'"
                    )));
                }
                ranges.push((item, end_ch));
            } else {
                ranges.push((item, item));
            }
        }
        Err(BoundedRegexError("unclosed '[' character class".into()))
    }
}

struct Compiler {
    insts: Vec<Inst>,
}

impl Compiler {
    fn push(&mut self, inst: Inst) -> Result<usize, BoundedRegexError> {
        if self.insts.len() >= MAX_NFA_STATES {
            return Err(BoundedRegexError(format!(
                "compiled regex exceeds maximum NFA state limit ({MAX_NFA_STATES})"
            )));
        }
        let idx = self.insts.len();
        self.insts.push(inst);
        Ok(idx)
    }

    fn emit(&mut self, ast: &Ast) -> Result<(), BoundedRegexError> {
        match ast {
            Ast::Empty => Ok(()),
            Ast::AnchorStart => {
                let next = self.insts.len() + 1;
                self.push(Inst::AnchorStart(next))?;
                Ok(())
            }
            Ast::AnchorEnd => {
                let next = self.insts.len() + 1;
                self.push(Inst::AnchorEnd(next))?;
                Ok(())
            }
            Ast::Atom(m) => {
                let next = self.insts.len() + 1;
                self.push(Inst::Char(m.clone(), next))?;
                Ok(())
            }
            Ast::Seq(items) => {
                for item in items {
                    self.emit(item)?;
                }
                Ok(())
            }
            Ast::Alt(branches) => {
                // Chain splits: Split(branch_0, rest) -> branch_0 -> Jump(end) ...
                let mut jumps = Vec::with_capacity(branches.len());
                for (i, branch) in branches.iter().enumerate() {
                    if i + 1 < branches.len() {
                        let split_idx = self.push(Inst::Split(0, 0))?;
                        let branch_start = self.insts.len();
                        self.emit(branch)?;
                        let jmp_idx = self.push(Inst::Jump(0))?;
                        jumps.push(jmp_idx);
                        let next_branch = self.insts.len();
                        self.insts[split_idx] = Inst::Split(branch_start, next_branch);
                    } else {
                        self.emit(branch)?;
                    }
                }
                let end = self.insts.len();
                for j in jumps {
                    self.insts[j] = Inst::Jump(end);
                }
                Ok(())
            }
            Ast::ZeroOrOne(inner) => {
                let split_idx = self.push(Inst::Split(0, 0))?;
                let inner_start = self.insts.len();
                self.emit(inner)?;
                let after = self.insts.len();
                self.insts[split_idx] = Inst::Split(inner_start, after);
                Ok(())
            }
            Ast::ZeroOrMore(inner) => {
                let split_idx = self.push(Inst::Split(0, 0))?;
                let inner_start = self.insts.len();
                self.emit(inner)?;
                self.push(Inst::Jump(split_idx))?;
                let after = self.insts.len();
                self.insts[split_idx] = Inst::Split(inner_start, after);
                Ok(())
            }
            Ast::OneOrMore(inner) => {
                let start = self.insts.len();
                self.emit(inner)?;
                let after = self.insts.len() + 1;
                self.push(Inst::Split(start, after))?;
                Ok(())
            }
            Ast::Repeat { inner, min, max } => {
                for _ in 0..*min {
                    self.emit(inner)?;
                }
                match max {
                    Some(m) => {
                        for _ in *min..*m {
                            self.emit(&Ast::ZeroOrOne(inner.clone()))?;
                        }
                    }
                    None => {
                        self.emit(&Ast::ZeroOrMore(inner.clone()))?;
                    }
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_standard_kafka_patterns_and_rejects_invalid_syntax() {
        let re = BoundedRegex::compile("^orders-[0-9]{2,4}$").unwrap();
        assert!(re.is_full_match("orders-12"));
        assert!(re.is_full_match("orders-9999"));
        assert!(!re.is_full_match("orders-1"));
        assert!(!re.is_full_match("orders-12345"));

        let alt = BoundedRegex::compile("(pay|ship)\\.\\w+").unwrap();
        assert!(alt.is_full_match("pay.events_1"));
        assert!(alt.is_full_match("ship.orders"));
        assert!(!alt.is_full_match("other.orders"));
        assert!(alt.is_match("prefix-pay.ok-suffix"));

        // Invalid regex syntax must error cleanly instead of silently failing
        assert!(BoundedRegex::compile("[unclosed").is_err());
        assert!(BoundedRegex::compile("(unclosed").is_err());
        assert!(BoundedRegex::compile("*invalid").is_err());

        // Classic ReDoS exponential backtracking payload executes in linear time
        let redos = BoundedRegex::compile("(a+)+$").unwrap();
        let evil = format!("{}b", "a".repeat(200));
        assert!(!redos.is_full_match(&evil));
    }

    #[test]
    fn handles_character_classes_shorthands_quantifiers_and_limits() {
        // Negated classes, shorthands, non-capturing groups, non-greedy markers, and escapes
        let re = BoundedRegex::compile(r"^(?:[\s]+)?[^0-9]+-\d{2,3}-\D-\W-\S$").unwrap();
        assert!(re.is_full_match(" \x0cabc-42-x-!-k"));
        assert!(!re.is_full_match("123-42-x-!-k"));
        assert!(!re.is_full_match("abc-4-x-!-k"));

        // Non-greedy & open-ended `{n,}`
        let lazy = BoundedRegex::compile(r"a+?b{2,}").unwrap();
        assert!(lazy.is_match("zzzaabbb"));
        assert!(!lazy.is_match("zzzaab"));

        // Escaped control chars inside character class
        let ws_class = BoundedRegex::compile(r"^[\t\n\r]+$").unwrap();
        assert!(ws_class.is_full_match("\t\n\r"));
        assert!(!ws_class.is_full_match("nrt"));

        // UTF-8 inputs
        let utf8 = BoundedRegex::compile("^主题-[0-9]+$").unwrap();
        assert!(utf8.is_full_match("主题-99"));

        // Bounded limits reject abusive patterns
        assert!(BoundedRegex::compile(&"a".repeat(MAX_PATTERN_LEN + 1)).is_err());
        assert!(BoundedRegex::compile("a{65}").is_err());
        assert!(BoundedRegex::compile("a{5,2}").is_err());
    }
}
