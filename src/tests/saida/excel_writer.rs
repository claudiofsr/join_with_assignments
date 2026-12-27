use super::*;
use crate::ExcelMemoryMode;

#[test]
fn modos_de_memoria_gravam_texto_data_e_nulos() -> PolarsResult<()> {
    let data = Series::new("Data".into(), [19_000i32]).cast(&DataType::Date)?;
    let texto = Series::new("Texto".into(), [Some("chave fictícia")]);
    let vazio = Series::new("Vazio".into(), [None::<&str>]);
    let df = DataFrame::new(1, vec![data.into(), texto.into(), vazio.into()])?;
    let mut writer = PolarsExcelWriter::new();
    writer.set_freeze_panes(1, 0);
    for modo in [
        ExcelMemoryMode::Constant,
        ExcelMemoryMode::Low,
        ExcelMemoryMode::Memory,
    ] {
        let mut workbook = rust_xlsxwriter::Workbook::new();
        {
            let ws = modo
                .add_worksheet_to_workbook(&mut workbook)
                .expect("modo válido");
            writer.write_dataframe_to_worksheet(&df, ws, 0, 0)?;
        }
        assert!(!workbook.save_to_buffer().expect("buffer").is_empty());
    }
    Ok(())
}
