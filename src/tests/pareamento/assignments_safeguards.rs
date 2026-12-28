use super::*;

/// A verificação EFD x Docs Fiscais rotula a igualdade de valores na ordem correta
/// e devolve nulo quando a chave está ausente ou nada coincide.
#[test]
fn check_correlation_rotula_igualdade_de_valores() -> JoinResult<()> {
    let df = df![
        coluna(Left, "ncm") => ["1111.11.11","1111.11.11","1111.11.11","1111.11.11","1234.56.78","1111.11.11","1111.11.11"],
        coluna(Right, "ncm") => ["9999.99.99","9999.99.99","9999.99.99","9999.99.99","1234.56.78","9999.99.99","9999.99.99"],
        coluna(Left, "valor_bc") => [100.0,100.0,200.0,200.0,300.0,100.0,400.0],
        coluna(Left, "valor_item") => [1.0,1.0,100.0,100.0,1.0,1.0,1.0],
        coluna(Right, "valor_item") => [100.0,200.0,100.0,300.0,999.0,100.0,999.0],
        coluna(Right, "valor_bc_icms") => [999.0,100.0,999.0,100.0,999.0,999.0,999.0],
        coluna(Right, "chave") => [Some("k"),Some("k"),Some("k"),Some("k"),Some("k"),None,Some("k")],
    ]?;
    let out = check_correlation_between_dataframes(df.lazy())?;
    let obtido: Vec<Option<&str>> = out
        .column(coluna(Middle, "verificacao"))?
        .str()?
        .iter()
        .collect();
    assert_eq!(
        obtido,
        vec![
            Some("Base de Cálculo das Contribuições == Nota Proporcional"),
            Some("Base de Cálculo das Contribuições == Base de Cálculo do ICMS"),
            Some("Valor Total do Item == Nota Proporcional"),
            Some("Valor Total do Item == Base de Cálculo do ICMS"),
            Some("Código NCN da EFD == Código NCM do Doc Fiscal"),
            None,
            None,
        ]
    );
    Ok(())
}

/// Itens de NFe com valor não positivo são descartados; CTe não sofre esse filtro.
#[test]
fn groupby_fazyframe_b_filtra_itens_nfe_nao_positivos() -> JoinResult<()> {
    let df = df![
        coluna(Right, "chave") => ["K1", "K1", "K2"],
        coluna(Right, "origem") => ["NFe", "NFe", "CTe"],
        coluna(Right, "count_lines") => [0u32, 1, 2],
        coluna(Right, "valor_item") => [10.0, 0.0, 0.0],
        coluna(Right, "ncm") => ["1111.11.11", "1111.11.11", "2222.22.22"],
        coluna(Right, "descricao_mercadoria") => ["X", "Y", "Z"],
        coluna(Right, "aliq_pis") => [1.65, 1.65, 1.65],
        coluna(Right, "aliq_cof") => [7.6, 7.6, 7.6],
    ]?;
    let out = groupby_fazyframe_b(df.lazy())?
        .sort([coluna(Right, "chave")], Default::default())
        .collect()?;
    assert_eq!(out.height(), 2);
    let k1 = out
        .column("Valores dos Itens da Nota Fiscal NFE")?
        .list()?
        .get_as_series(0)
        .unwrap();
    assert_eq!(k1.f64()?.get(0), Some(10.0));
    assert_eq!(k1.len(), 1, "item NFe de valor zero deve ser filtrado");
    Ok(())
}

/// O join interno mantém somente as chaves presentes nos dois lados.
#[test]
fn join_lazyframes_mantem_chaves_comuns() -> JoinResult<()> {
    let lf_a = df![coluna(Left, "chave") => ["K", "SO-EFD"]]?.lazy();
    let lf_b = df![coluna(Right, "chave") => ["K", "SO-NFE"]]?.lazy();
    let out = join_lazyframes(lf_a, lf_b)?;
    assert_eq!(out.height(), 1);
    Ok(())
}

/// O join interno por chave seguido do pareamento de Munkres correlaciona as linhas.
#[test]
fn join_lazyframes_aplica_munkres_assignments() -> JoinResult<()> {
    let lista = |v: &[f64]| Some(Series::new("".into(), v));
    let linhas = |v: &[u64]| Some(Series::new("".into(), v));
    let textos = || Some(Series::new("".into(), ["", ""]));
    let lf_a = df![
        coluna(Left, "chave") => ["K"],
        coluna(Left, "count_lines") => [linhas(&[0, 1])],
        VALORES_EFD => [lista(&[1.0, 2.0])],
        coluna(Left, "ncm") => [textos()],
    ]?
    .lazy();
    let lf_b = df![
        coluna(Right, "chave") => ["K"],
        coluna(Right, "count_lines") => [linhas(&[5, 6])],
        VALORES_NFE => [lista(&[1.0, 2.0])],
        coluna(Right, "ncm") => [textos()],
    ]?
    .lazy();
    let out = correlacionar_linhas(&join_lazyframes(lf_a, lf_b)?)?;
    let obtido: Vec<u64> = out
        .column(coluna(Right, "count_lines"))?
        .u64()?
        .iter()
        .flatten()
        .collect();
    assert_eq!(obtido, vec![5, 6]);
    Ok(())
}
