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
