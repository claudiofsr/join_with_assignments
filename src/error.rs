use confy::ConfyError;
use pathfinding::matrix::MatrixFormatError;
use polars::prelude::PolarsError;
use std::{io, path::PathBuf};
use thiserror::Error;

use crate::DVError;

/**
Tipo de resultado que simplifica as assinaturas das funções,

com o erro próprio `JoinError`.

As funções retornam `JoinResult<T>` e propagam os erros com `?`.
*/
pub type JoinResult<T> = Result<T, JoinError>;

/**
Erro próprio do join_with_assignments.

Reúne todos os erros que a aplicação pode produzir.

A crate `thiserror` deriva a trait `Error` e implementa `Display`
por meio do atributo `#[error(...)]`.
*/
#[derive(Error, Debug)]
pub enum JoinError {
    #[error("Confy error: {0}")]
    Confy(#[from] ConfyError),

    // Erros de leitura do CSV (colunas inconsistentes, dados inválidos etc.).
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

    #[error("Value out of i64 bounds during weight matrix generation: {value}")]
    I64OutOfBounds { value: f64 },

    // Erros de entrada e saída;
    // `#[from]` converte io::Error em JoinError::Io.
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

    // Erros do Polars.
    // `#[from]` faz a conversão; cobre os erros das operações,
    // como planos lazy inválidos, casts e expressões regulares incorretas.
    #[error("Polars error: {0}")]
    Polars(#[from] PolarsError),

    /// Erro propagado pela biblioteca de processamento de imagens.
    #[error("System error: {0}")]
    System(#[from] sysinfo::Error),

    #[error("TOML error: {0}")]
    Toml(#[from] toml::ser::Error),

    // Adicione esta variante:
    #[error("Excel error: {0}")]
    Xlsx(#[from] rust_xlsxwriter::XlsxError),

    /// O slice de entrada não contém o número esperado de DataFrames.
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

    // Erros não cobertos pelas variantes específicas,
    // descritos por uma String; usar com parcimônia.
    #[error("Other error: {0}")]
    Other(String),
}

// Converte uma String em JoinError,
// para aproveitar mensagens de erro genéricas.
impl From<String> for JoinError {
    fn from(err: String) -> JoinError {
        // Preferir as variantes específicas; `Other` é o último recurso.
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
