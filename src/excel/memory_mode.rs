use clap::ValueEnum;
use rust_xlsxwriter::{Workbook, Worksheet};
use serde::{Deserialize, Serialize};

use crate::JoinResult;

/// Estratégias de consumo de memória para a geração do documento Excel.
#[derive(Default, ValueEnum, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExcelMemoryMode {
    /// Perfil de memória constante: grava progressivamente os dados em disco.
    Constant,
    /// Perfil de baixa memória com uso de strings compartilhadas.
    #[default]
    Low,
    /// Workbook inteiro em memória, com geração paralela via Rayon.
    Memory,
}

impl ExcelMemoryMode {
    /// Indica se o modo se beneficia da execução paralela do Rayon.
    #[inline]
    pub fn is_parallel(self) -> bool {
        matches!(self, Self::Memory)
    }

    /// Cria e associa uma planilha ao Workbook conforme o perfil de alocação.
    pub fn add_worksheet_to_workbook(self, workbook: &mut Workbook) -> JoinResult<&mut Worksheet> {
        let worksheet = match self {
            Self::Constant => workbook.add_worksheet_with_constant_memory()?,
            Self::Low => workbook.add_worksheet_with_low_memory()?,
            Self::Memory => workbook.add_worksheet(),
        };
        Ok(worksheet)
    }
}

#[cfg(test)]
mod tests_memory_mode {
    use super::*;

    #[test]
    fn padrao_e_baixo_e_apenas_memory_e_paralelo() {
        assert_eq!(ExcelMemoryMode::default(), ExcelMemoryMode::Low);
        assert!(ExcelMemoryMode::Memory.is_parallel());
        assert!(!ExcelMemoryMode::Low.is_parallel());
        assert!(!ExcelMemoryMode::Constant.is_parallel());
    }

    #[test]
    fn cada_modo_cria_planilha_nomeavel() -> JoinResult<()> {
        for modo in [
            ExcelMemoryMode::Constant,
            ExcelMemoryMode::Low,
            ExcelMemoryMode::Memory,
        ] {
            let mut workbook = Workbook::new();
            modo.add_worksheet_to_workbook(&mut workbook)?
                .set_name("EFD (original)")?;
            assert!(!workbook.save_to_buffer()?.is_empty());
        }
        Ok(())
    }
}
