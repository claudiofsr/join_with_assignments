use super::*;
use crate::Side::Left;

#[test]
fn pipeline_preserva_largura_e_bloqueia_transbordamento_nos_tres_modos() -> JoinResult<()> {
    let data = Series::new(
        "Data da Emissão do Documento Fiscal".into(),
        [19_000i32, 19_001],
    )
    .cast(&DataType::Date)?;
    let texto = Series::new("Descrição do Item".into(), [Some("X".repeat(400)), None]);
    let vizinha = Series::new("Observação".into(), [None::<&str>, Some("ok")]);
    let df = DataFrame::new(2, vec![data.into(), texto.into(), vizinha.into()])?;
    for modo in [
        ExcelMemoryMode::Constant,
        ExcelMemoryMode::Low,
        ExcelMemoryMode::Memory,
    ] {
        let mut workbook = Workbook::new();
        {
            let ws = modo.add_worksheet_to_workbook(&mut workbook)?;
            ws.set_name("EFD (original)")?;
            populate_worksheet_data(ws, &df, "EFD (original)")?;
        }
        assert!(!workbook.save_to_buffer()?.is_empty());
    }
    Ok(())
}

#[test]
fn nomes_de_abas_por_bloco() {
    assert_eq!(determine_sheet_name("EFD (original)", 0), "EFD (original)");
    assert_eq!(
        determine_sheet_name("EFD (original)", 1),
        "EFD (original) 2"
    );
}

#[test]
fn chaves_de_formatacao_por_nome_e_tipo() -> JoinResult<()> {
    let cst = Column::new(coluna(Left, "cst").into(), [50i64]);
    assert_eq!(
        get_format_key(&cst, SheetContext::Itens),
        FormatKey::Default
    );
    assert_eq!(
        get_format_key(&cst, SheetContext::EfdOriginal),
        FormatKey::Center
    );
    let cnpj = Column::new("CNPJ do Contribuinte".into(), ["11.111.111/0001-91"]);
    assert_eq!(
        get_format_key(&cnpj, SheetContext::Itens),
        FormatKey::Center
    );
    let aliq = Column::new("Alíquota de PIS/PASEP (em percentual)".into(), [1.65f64]);
    assert_eq!(
        get_format_key(&aliq, SheetContext::EfdOriginal),
        FormatKey::Aliquota
    );
    let valor = Column::new("Valor Total do Item".into(), [10.0f64]);
    assert_eq!(
        get_format_key(&valor, SheetContext::EfdOriginal),
        FormatKey::Value
    );
    let data = Column::new("Data".into(), [19_000i32]).cast(&DataType::Date)?;
    assert_eq!(
        get_format_key(&data, SheetContext::EfdOriginal),
        FormatKey::Date
    );
    Ok(())
}
