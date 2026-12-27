//! # Bloqueio de transbordamento visual em passagem única (zero alocação).
//!
//! Quando uma célula vazia está imediatamente à direita de uma coluna de texto
//! não vazia, o escritor grava `" "` na mesma passagem da escrita, impedindo que
//! o texto longo transborde sobre a célula vizinha. O espaço injetado não
//! propaga o bloqueio em cadeia (semântica do guard original do `read_xml`).

use polars::prelude::AnyValue;
use serde::{Deserialize, Serialize};

/// Classificação mínima de um campo para fins de transbordamento.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FieldKind {
    Empty,
    NonEmptyText,
    Other,
}

impl FieldKind {
    /// Classifica um valor do Polars sem alocar memória.
    pub fn de(valor: &AnyValue) -> Self {
        match valor {
            AnyValue::Null => Self::Empty,
            AnyValue::String(s) => Self::de_texto(s),
            AnyValue::StringOwned(s) => Self::de_texto(s.as_str()),
            _ => Self::Other,
        }
    }

    fn de_texto(s: &str) -> Self {
        if s.trim().is_empty() {
            Self::Empty
        } else {
            Self::NonEmptyText
        }
    }
}

/// Estado de uma linha: apenas se a célula anterior era texto não vazio.
#[derive(Debug, Default)]
pub struct OverflowGuard {
    texto_anterior: bool,
}

impl OverflowGuard {
    pub fn new() -> Self {
        Self::default()
    }

    /// Decide se a célula atual (vazia) deve receber `" "` para bloquear o
    /// transbordamento do texto à esquerda; atualiza o estado da linha.
    pub fn bloquear(&mut self, esquerda_e_texto: bool, atual: FieldKind) -> bool {
        let bloquear = esquerda_e_texto && self.texto_anterior && atual == FieldKind::Empty;
        self.texto_anterior = atual == FieldKind::NonEmptyText;
        bloquear
    }
}

#[cfg(test)]
#[path = "../../tests/saida/overflow_guard.rs"]
mod tests_overflow_guard;
