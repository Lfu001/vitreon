use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::{
    migration::Encoding,
    persistent_scalar::{ScalarType, Value},
};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum CheckArgument {
    None,
    Literal(Value),
    Column(String),
    Parameter(usize),
    Projection([u8; 32]),
}

pub(crate) struct SchemaExpression {
    pub(super) operation: &'static str,
    pub(super) operands: Vec<Arc<Self>>,
    pub(super) scalar: ScalarType,
    pub(super) argument: CheckArgument,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Step {
    operation: String,
    operands: usize,
    scalar: ScalarType,
    argument: CheckArgument,
}

/// A flat postorder expression descriptor. Children precede their parent and
/// each operator consumes the last entries of the digest stack in input order.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CheckProgram(Vec<Step>);

impl CheckProgram {
    pub(crate) fn uses_parameters(&self) -> bool {
        self.0
            .iter()
            .any(|step| matches!(step.argument, CheckArgument::Parameter(_)))
    }

    pub(crate) fn column_types(&self) -> impl Iterator<Item = (&str, ScalarType)> {
        self.0.iter().filter_map(|step| match &step.argument {
            CheckArgument::Column(name) => Some((name.as_str(), step.scalar)),
            _ => None,
        })
    }

    pub(crate) fn columns(&self) -> Vec<&str> {
        let mut names: Vec<_> = self.column_types().map(|(name, _)| name).collect();
        names.sort_unstable();
        names.dedup();
        names
    }

    pub(crate) fn new(expression: &SchemaExpression) -> Self {
        let mut program = Vec::new();
        let mut pending = vec![(expression, false)];
        while let Some((node, visited)) = pending.pop() {
            if visited {
                program.push(Step {
                    operation: node.operation.to_owned(),
                    operands: node.operands.len(),
                    scalar: node.scalar,
                    argument: node.argument.clone(),
                });
            } else {
                pending.push((node, true));
                pending.extend(
                    node.operands
                        .iter()
                        .rev()
                        .map(|child| (child.as_ref(), false)),
                );
            }
        }
        Self(program)
    }

    pub(crate) fn fingerprint(&self) -> Option<[u8; 32]> {
        let mut stack = Vec::<[u8; 32]>::new();
        for step in &self.0 {
            let children = stack.len().checked_sub(step.operands)?;
            let mut logical = Encoding::new(b"vitreon.schema.expression.v1");
            logical.string(&step.operation);
            logical.u64(step.operands as u64);
            for child in stack.drain(children..) {
                logical.raw(&child);
            }
            step.scalar.encode_history(&mut logical);
            match &step.argument {
                CheckArgument::None => {}
                CheckArgument::Literal(value) => value.encode_history(&mut logical),
                CheckArgument::Column(name) => logical.string(name),
                CheckArgument::Parameter(index) => logical.u64(*index as u64),
                CheckArgument::Projection(digest) => logical.raw(digest),
            }
            stack.push(logical.digest());
        }
        match stack.as_slice() {
            [result] => Some(*result),
            _ => None,
        }
    }

    pub(crate) fn rename_column(&mut self, old: &str, new: &str) {
        for step in &mut self.0 {
            if let CheckArgument::Column(name) = &mut step.argument
                && name == old
            {
                *name = new.to_owned();
            }
        }
    }
}
