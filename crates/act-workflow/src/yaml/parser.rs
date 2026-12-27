//! Event-level YAML parser adapter.
//!
//! `saphyr-parser` emits YAML 1.2 events while leaving scalar type resolution
//! to the consumer. Collecting those events into our arena mirror keeps
//! anchors and aliases visible long enough to validate them.

use super::YamlError;
use super::ast::{Ast, NodeId, NodeKind};
use saphyr_parser::{Event, Parser, ScalarStyle, Tag};
use std::collections::HashMap;

const MAX_AST_DEPTH: usize = 256;

/// Parses one YAML document into an arena plus its root node.
pub(crate) fn parse_ast(input: &str) -> Result<(Ast, NodeId), YamlError> {
    let mut parser = Parser::new_from_str(input);
    let mut events = Vec::new();
    while let Some(next) = parser.next_event() {
        let (event, span) = next.map_err(|err| YamlError::Syntax(err.to_string()))?;
        let is_end = matches!(event, Event::StreamEnd);
        events.push((event, span));
        if is_end {
            break;
        }
    }

    let mut index = 0;
    while index < events.len() {
        match &events[index].0 {
            Event::StreamStart => index += 1,
            Event::DocumentStart(_) => break,
            Event::StreamEnd => return Err(YamlError::EmptyDocument),
            _ => return Err(YamlError::Syntax("expected document start".to_owned())),
        }
    }
    if index >= events.len() {
        return Err(YamlError::EmptyDocument);
    }
    index += 1; // consume DocumentStart
    if index >= events.len() || matches!(&events[index].0, Event::DocumentEnd) {
        return Err(YamlError::EmptyDocument);
    }

    let mut ast = Ast::new();
    let mut anchors = HashMap::new();
    let root = build_node(&events, &mut index, &mut ast, &mut anchors, 0)?;
    if is_implicit_empty_scalar(ast.node(root))
        && let Some((next_event, next_span)) = events.get(index)
        && matches!(next_event, Event::DocumentEnd | Event::StreamEnd)
    {
        let node = ast.node_mut(root);
        node.line = next_span.start.line();
        node.column = next_span.start.col() + 1;
    }
    Ok((ast, root))
}

fn is_implicit_empty_scalar(node: &super::ast::Node) -> bool {
    node.tag.is_none()
        && matches!(
            &node.kind,
            NodeKind::Scalar { value, style } if value.is_empty() && *style == ScalarStyle::Plain
        )
}

fn build_node(
    events: &[(Event<'_>, saphyr_parser::Span)],
    index: &mut usize,
    ast: &mut Ast,
    anchors: &mut HashMap<usize, NodeId>,
    depth: usize,
) -> Result<NodeId, YamlError> {
    if depth > MAX_AST_DEPTH {
        return Err(YamlError::DepthExceeded);
    }
    let Some((event, span)) = events.get(*index).cloned() else {
        return Err(YamlError::Syntax(
            "unexpected end of YAML document".to_owned(),
        ));
    };
    *index += 1;
    // saphyr markers are one-based lines and zero-based character columns;
    // convert the column to one-based.
    let line = span.start.line();
    let column = span.start.col() + 1;
    let set_position = |ast: &mut Ast, node: NodeId| {
        let slot = ast.node_mut(node);
        slot.line = line;
        slot.column = column;
    };

    match event {
        Event::Alias(anchor_id) => {
            let target = anchors.get(&anchor_id).copied();
            let node = ast.alloc(NodeKind::Alias(target));
            set_position(ast, node);
            Ok(node)
        }
        Event::Scalar(value, style, anchor_id, tag) => {
            let node = ast.alloc(NodeKind::Scalar {
                value: value.into_owned(),
                style,
            });
            set_position(ast, node);
            if let Some(tag) = tag {
                ast.node_mut(node).tag = Some(format_tag(&tag));
            }
            if anchor_id != 0 {
                anchors.insert(anchor_id, node);
            }
            Ok(node)
        }
        Event::SequenceStart(anchor_id, tag) => {
            let node = ast.alloc(NodeKind::Sequence(Vec::new()));
            set_position(ast, node);
            if let Some(tag) = tag {
                ast.node_mut(node).tag = Some(format_tag(&tag));
            }
            if anchor_id != 0 {
                anchors.insert(anchor_id, node);
            }
            let mut items = Vec::new();
            loop {
                let Some((next, _)) = events.get(*index) else {
                    return Err(YamlError::Syntax("unterminated YAML sequence".to_owned()));
                };
                if matches!(next, Event::SequenceEnd) {
                    *index += 1;
                    break;
                }
                items.push(build_node(events, index, ast, anchors, depth + 1)?);
            }
            ast.node_mut(node).kind = NodeKind::Sequence(items);
            Ok(node)
        }
        Event::MappingStart(anchor_id, tag) => {
            let node = ast.alloc(NodeKind::Mapping(Vec::new()));
            set_position(ast, node);
            if let Some(tag) = tag {
                ast.node_mut(node).tag = Some(format_tag(&tag));
            }
            if anchor_id != 0 {
                anchors.insert(anchor_id, node);
            }
            let mut pairs = Vec::new();
            loop {
                let Some((next, _)) = events.get(*index) else {
                    return Err(YamlError::Syntax("unterminated YAML mapping".to_owned()));
                };
                if matches!(next, Event::MappingEnd) {
                    *index += 1;
                    break;
                }
                let key = build_node(events, index, ast, anchors, depth + 1)?;
                let Some((next, _)) = events.get(*index) else {
                    return Err(YamlError::Syntax("missing mapping value".to_owned()));
                };
                if matches!(next, Event::MappingEnd) {
                    return Err(YamlError::Syntax("missing mapping value".to_owned()));
                }
                let value = build_node(events, index, ast, anchors, depth + 1)?;
                pairs.push((key, value));
            }
            ast.node_mut(node).kind = NodeKind::Mapping(pairs);
            Ok(node)
        }
        other => Err(YamlError::Syntax(format!(
            "unexpected YAML event {other:?}"
        ))),
    }
}

fn format_tag(tag: &Tag) -> String {
    let full = format!("{}{}", tag.handle, tag.suffix);
    if let Some(suffix) = full.strip_prefix("tag:yaml.org,2002:") {
        format!("!!{suffix}")
    } else if tag.handle.is_empty() {
        if tag.suffix == "!" {
            "!".to_owned()
        } else {
            tag.suffix.clone()
        }
    } else if tag.handle == "!" {
        format!("!{}", tag.suffix)
    } else {
        full
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tag(handle: &str, suffix: &str) -> Tag {
        Tag {
            handle: handle.to_owned(),
            suffix: suffix.to_owned(),
        }
    }

    #[test]
    fn format_tag_canonicalizes_core_and_local_handles() {
        assert_eq!(format_tag(&tag("tag:yaml.org,2002:", "str")), "!!str");
        assert_eq!(format_tag(&tag("", "tag:yaml.org,2002:str")), "!!str");
        assert_eq!(format_tag(&tag("tag:yaml.org,2002:", "int")), "!!int");
        assert_eq!(format_tag(&tag("!", "foo")), "!foo");
        assert_eq!(format_tag(&tag("", "!")), "!");
        assert_eq!(format_tag(&tag("!", "")), "!");
        assert_eq!(
            format_tag(&tag("", "tag:example.com,2024:foo")),
            "tag:example.com,2024:foo"
        );
        assert_eq!(format_tag(&tag("!e!", "foo")), "!e!foo");
    }
}
