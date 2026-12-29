use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Default, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ResultFormat {
    #[default]
    Rows,
    Columnar,
}
#[derive(Debug, Serialize)]
pub struct Column {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
}
#[derive(Debug, thiserror::Error)]
#[error("row {row} has {actual} cells, expected {expected}")]
pub struct RowWidthError {
    pub row: usize,
    pub actual: usize,
    pub expected: usize,
}

impl ResultFormat {
    pub fn serialize_rows(
        &self,
        columns: &[Column],
        rows: Vec<Vec<Value>>,
    ) -> Result<Value, RowWidthError> {
        for (row, cells) in rows.iter().enumerate() {
            if cells.len() != columns.len() {
                return Err(RowWidthError {
                    row,
                    actual: cells.len(),
                    expected: columns.len(),
                });
            }
        }
        match self {
            Self::Rows => Ok(json!({"columns":columns,"rows":rows})),
            Self::Columnar => {
                let mut values = vec![Vec::new(); columns.len()];
                for row in rows {
                    for (column, cell) in values.iter_mut().zip(row) {
                        column.push(cell)
                    }
                }
                let columns: Vec<_> = columns
                    .iter()
                    .zip(values)
                    .map(|(c, v)| json!({"name":c.name,"type":c.data_type,"values":v}))
                    .collect();
                Ok(json!({"columns":columns}))
            }
        }
    }
}
