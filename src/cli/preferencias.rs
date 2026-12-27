use crate::ExcelMemoryMode;
use serde::{Deserialize, Serialize};

/// Preferências gravadas no arquivo de configuração e reaproveitadas entre execuções.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Preferencias {
    pub delimiter_input_1: char,
    pub delimiter_input_2: char,
    pub delimiter_output: char,
    pub memory_mode: ExcelMemoryMode,
}

impl Default for Preferencias {
    fn default() -> Self {
        Preferencias {
            delimiter_input_1: '|',
            delimiter_input_2: ';',
            delimiter_output: ';',
            memory_mode: ExcelMemoryMode::default(),
        }
    }
}
