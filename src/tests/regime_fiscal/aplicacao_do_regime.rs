use super::*; // Importa tudo do módulo pai.
use crate::JoinResult;

// Cria um LazyFrame básico para os testes.
fn create_test_dataframe() -> PolarsResult<DataFrame> {
    df! {
        "Código NCM" => &["3100.00.00", "12011000", "50000000", "00000000", "22071000", "1030000"],
        "Descrição do Item" => &["FERTILIZANTE UREIA", "Semente de Soja", "CADEIRA", "PRODUTO GENERICO", "Álcool", "Produto Crédito"],
        "Código NCM : NF Item (Todos)" => &["31000000", "12011000", "50000000", "00000000", "22071000", "1000000"],
        "Descrição da Mercadoria/Serviço : NF Item (Todos)" => &["UREIA AGRÍCOLA", "Muda de Milho", "MESA", "OUTRO PRODUTO", "Álcool Carburante", "Produto com Crédito"],
        "Tipo de Operação" => &[1, 1, 1, 2, 2, 1], // operacoes_de_entrada_ou_saida
    }
}

#[test]
fn test_adicionar_coluna_de_aliquota_zero() -> JoinResult<()> {
    let df = create_test_dataframe()?;

    // A nova coluna não deve existir.
    assert!(df.column("Alíquota Zero").is_err());

    let result_lf = adicionar_coluna_de_aliquota_zero(df.lazy());
    let df = result_lf?.collect()?;

    println!("df: {df}");

    // A nova coluna deve existir.
    assert!(df.column("Alíquota Zero").is_ok());

    // Confere os valores da nova coluna.
    let aliquota_zero_col = df.column("Alíquota Zero")?.str()?;

    assert_eq!(
        aliquota_zero_col.get(0),
        Some(
            "NCM 3100.00.00 : Alíquota Zero - Lei nº 10.925/2004, Art. 1º, Inciso I (Adubos ou Fertilizantes do Capítulo 31 e suas Matérias-Primas)."
        )
    );
    assert_eq!(
        aliquota_zero_col.get(1),
        Some(
            "NCM 12011000 : Alíquota Zero - Lei nº 10.925/2004, Art. 1º, Inciso III (Sementes destinadas à semeadura em conformidade com a Lei nº 10.711/2003)."
        )
    );
    assert_eq!(aliquota_zero_col.get(2), None); // No match
    assert_eq!(aliquota_zero_col.get(3), None); // No match
    assert_eq!(aliquota_zero_col.get(4), None); // há correspondência, mas não neste regime
    assert_eq!(aliquota_zero_col.get(5), None); // há correspondência, mas não neste regime

    // As colunas temporárias foram removidas.
    assert!(df.column("Coluna Temporária A").is_err());
    assert!(df.column("Coluna Temporária B").is_err());

    Ok(())
}

#[test]
fn test_adicionar_coluna_de_credito_presumido() -> JoinResult<()> {
    let df = create_test_dataframe()?;
    let result_lf = adicionar_coluna_de_credito_presumido(df.lazy());
    let df = result_lf?.collect()?;

    println!("df: {df}");

    assert!(df.column("Crédito Presumido").is_ok());

    let credito_presumido_col = df.column("Crédito Presumido")?.str()?;

    println!("credito_presumido_col: {credito_presumido_col:?}");

    assert_eq!(
        credito_presumido_col.get(5),
        Some(
            "NCM 1030000 : Crédito Presumido - Lei nº 12.350/2010, Art. 55 (Animais Vivos da Posição 01.03 e 01.05: Suínos ou Aves)."
        )
    );
    assert_eq!(credito_presumido_col.get(0), None);
    assert_eq!(credito_presumido_col.get(1), None);
    assert_eq!(credito_presumido_col.get(2), None);
    assert_eq!(credito_presumido_col.get(3), None);
    assert_eq!(credito_presumido_col.get(4), None);

    Ok(())
}

#[test]
fn test_adicionar_coluna_de_incidencia_monofasica() -> JoinResult<()> {
    let df = create_test_dataframe()?;
    let result_lf = adicionar_coluna_de_incidencia_monofasica(df.lazy());
    let df = result_lf?.collect()?;

    println!("df: {df}");

    assert!(df.column("Incidência Monofásica").is_ok());

    let incidencia_monofasica_col = df.column("Incidência Monofásica")?.str()?;

    println!("incidencia_monofasica_col: {incidencia_monofasica_col:?}");

    assert_eq!(
        incidencia_monofasica_col.get(4),
        Some(
            "NCM 22071000 : Incidência Monofásica - Lei nº 9.718/1998, Art. 5º (Etanol hidratado ou anidro, conforme redação da Lei Complementar nº 214/2025)."
        )
    );
    assert_eq!(incidencia_monofasica_col.get(0), None);
    assert_eq!(incidencia_monofasica_col.get(1), None);
    assert_eq!(incidencia_monofasica_col.get(2), None);
    assert_eq!(incidencia_monofasica_col.get(3), None);
    assert_eq!(incidencia_monofasica_col.get(5), None);

    Ok(())
}

#[test]
fn test_adicionar_coluna_no_empty_frame() -> JoinResult<()> {
    let df_empty = df! {
        "Código NCM" => Vec::<&str>::new(),
        "Descrição do Item" => Vec::<&str>::new(),
        "Código NCM : NF Item (Todos)" => Vec::<&str>::new(),
        "Descrição da Mercadoria/Serviço : NF Item (Todos)" => Vec::<&str>::new(),
        "Tipo de Operação" => Vec::<i64>::new(),
    }?;

    println!("df_empty: {df_empty}");

    let result_lf = adicionar_coluna_de_aliquota_zero(df_empty.lazy())?;
    let df_result = result_lf.collect()?;

    println!("df_result: {df_result}");

    // Com o frame vazio, a coluna é criada, também vazia.
    assert!(df_result.column("Alíquota Zero").is_ok());
    assert_eq!(df_result.height(), 0);

    Ok(())
}

#[test]
fn test_adicionar_coluna_with_all_null_ncm_description() -> JoinResult<()> {
    let df = df! {
        "Código NCM" => &[None::<&str>],
        "Descrição do Item" => &[None::<&str>],
        "Código NCM : NF Item (Todos)" => &[None::<&str>],
        "Descrição da Mercadoria/Serviço : NF Item (Todos)" => &[None::<&str>],
        "Tipo de Operação" => &[1],
    }?;

    println!("df: {df}");

    let result_lf = adicionar_coluna_de_aliquota_zero(df.lazy());
    let df_result = result_lf?.collect()?;

    println!("df_result: {df_result}");

    let aliquota_zero_col = df_result.column("Alíquota Zero")?.str()?;
    assert_eq!(aliquota_zero_col.get(0), None);

    Ok(())
}

#[test]
fn test_operacoes_de_entrada_ou_saida_filter() -> JoinResult<()> {
    let df = df! {
        "Código NCM" => &["31000000", "31000000"],
        "Descrição do Item" => &["FERTILIZANTE UREIA", "FERTILIZANTE UREIA"],
        "Código NCM : NF Item (Todos)" => &["31000000", "31000000"],
        "Descrição da Mercadoria/Serviço : NF Item (Todos)" => &["UREIA AGRÍCOLA", "UREIA AGRÍCOLA"],
        // Esta coluna comanda o filtro.
        "Tipo de Operação" => &[1, 3], // 1: Entrada e 3: Ajustes
    }?;
    println!("df: {df}");

    // A nova coluna não deve existir.
    assert!(df.column("Alíquota Zero").is_err());

    let result_lf = adicionar_coluna_de_aliquota_zero(df.lazy())?;
    let df_result = result_lf.collect()?;
    println!("df_result: {df_result}");

    // A nova coluna deve existir.
    assert!(df_result.column("Alíquota Zero").is_ok());

    let aliquota_zero_col = df_result.column("Alíquota Zero")?.str()?;
    println!("aliquota_zero_col: {aliquota_zero_col:?}");

    assert_eq!(
        aliquota_zero_col.get(0),
        Some(
            "NCM 31000000 : Alíquota Zero - Lei nº 10.925/2004, Art. 1º, Inciso I (Adubos ou Fertilizantes do Capítulo 31 e suas Matérias-Primas)."
        )
    );
    assert_eq!(aliquota_zero_col.get(1), None);

    Ok(())
}
