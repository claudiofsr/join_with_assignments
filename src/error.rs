use confy::ConfyError;
use pathfinding::matrix::MatrixFormatError;
use polars::prelude::PolarsError;
use std::{io, path::PathBuf};
use thiserror::Error;

use crate::chave::DVError;

/**
Result type to simplify function signatures.

This is a custom result type that uses our custom `JoinError` for the error type.

Functions can return `JoinResult<T>` and then use `?` to automatically propagate errors.
*/
pub type JoinResult<T> = Result<T, JoinError>;

/**
Custom error type for join_with_assignments.

This enum defines all the possible errors that can occur in the application.

We use the `thiserror` crate to derive the `Error` trait and automatically
implement `Display` using the `#[error(...)]` attribute.
*/
#[derive(Error, Debug)]
pub enum JoinError {
    #[error("Confy error: {0}")]
    Confy(#[from] ConfyError),

    #[error("Conversion error from '{from_type}' to '{to_type}': {reason}")]
    ConversionError {
        from_type: String,
        to_type: String,
        reason: String,
    },

    // Errors encountered while parsing CSV data (e.g., inconsistent columns, invalid data).
    #[error("CSV parsing error: {0} for file {1:?}")] // Adicionado PathBuf para contexto
    CSVReadError(PolarsError, PathBuf), // Alterado para PolarsError e PathBuf

    #[error("Failed to write Excel file to target path '{path}': {source}")]
    ExcelWriteError {
        path: String,
        #[source]
        source: rust_xlsxwriter::XlsxError,
    },

    // Adicione esta variante para capturar erros de formatação do write!
    #[error("Format error: {0}")]
    Fmt(#[from] std::fmt::Error),

    #[error("Value out of i64 bounds during matrix generation: {value}")]
    I64OutOfBounds { value: f64 },

    // Wrapper for standard IO errors.
    // The #[from] attribute automatically converts io::Error to JoinError::Io.
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error(
        "Incomplete CSV read configuration: {message}. File path: {file_path:?}, Delimiter: {delimiter:?}"
    )]
    IncompleteCsvConfig {
        message: String,
        file_path: Option<PathBuf>,
        delimiter: Option<char>,
    },

    #[error(
        "Invalid 'Side' value provided: '{0}'. The middle side is not valid for this operation."
    )]
    InvalidSide(String), // Armazenará o valor de Side que foi inválido (ex: "Middle")

    #[error(
        "fn munkres_assignments(),\n\
        Matrix creation error: {source}.\n\
        slice_a_len={slice_a_len}, slice_b_len={slice_b_len}\n"
    )]
    MatrixCreationError {
        #[source] // Indica que este é o erro original
        source: MatrixFormatError,
        slice_a_len: usize,
        slice_b_len: usize,
    },

    // Wrapper for Polars errors (from the Polars library).
    // #[from] handles conversion. Handles errors from Polars operations,
    // including invalid lazy plans or errors during execution (like bad casts or regex syntax).
    #[error("Polars error: {0}")]
    Polars(#[from] PolarsError),

    /// Error propagated from the image processing library.
    #[error("System error: {0}")]
    System(#[from] sysinfo::Error),

    #[error("TOML error: {0}")]
    Toml(#[from] toml::ser::Error),

    // Adicione esta variante:
    #[error("Excel error: {0}")]
    Xlsx(#[from] rust_xlsxwriter::XlsxError),

    /// Error returned when the input slice does not contain the expected number of DataFrames.
    #[error("Invalid DataFrame count: expected {expected}, found {found}")]
    InvalidDataFrameCount { expected: usize, found: usize },

    // Adicione esta variante em JoinError dentro de error.rs:
    #[error(
        "Mapping error: The column '{name}' is present in the DataFrame but was not defined in MyColumn."
    )]
    UnmappedColumn { name: String },

    #[error("Chave de acesso inválida: {0}")]
    InvalidKey(#[from] DVError),

    #[error("Modelo de documento fiscal inválido: {0}")]
    InvalidModel(String),

    #[error("CNPJ inválido: {0}")]
    InvalidCnpj(String),

    #[error("CPF inválido: {0}")]
    InvalidCpf(String),

    // A catch-all for other, less specific errors not covered by specific variants.
    // Uses a String to describe the error. Consider using this sparingly.
    #[error("Other error: {0}")]
    Other(String),
}

// Implementation of the From trait to convert a String into a JoinError.
// This allows us to easily convert generic error strings into our custom error type.
impl From<String> for JoinError {
    fn from(err: String) -> JoinError {
        // Prefer using specific error variants when possible, fallback to Other.
        JoinError::Other(err)
    }
}

impl From<JoinError> for PolarsError {
    fn from(err: JoinError) -> Self {
        match err {
            // Se já for um erro do Polars, extrai o erro original
            JoinError::Polars(polars_error) => polars_error,
            // Caso contrário, converte a descrição em um erro de computação do Polars
            _ => PolarsError::ComputeError(err.to_string().into()),
        }
    }
}
