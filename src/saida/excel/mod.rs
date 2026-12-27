//! # Geração de planilhas Excel
//!
//! Larguras por métricas reais (`auto_fit`), estilos por linha (`format`),
//! estratégias de memória (`memory_mode`), bloqueio de transbordamento
//! (`overflow_guard`) e escrita row-major (`excel_writer`).

mod all_data;
mod auto_fit;
mod excel_writer;
mod format;
mod memory_mode;
mod overflow_guard;
mod writer;

pub use all_data::AllData;
pub use auto_fit::ColumnFormat;
pub use excel_writer::PolarsExcelWriter;
pub use format::*;
pub use memory_mode::ExcelMemoryMode;
pub use writer::*;
