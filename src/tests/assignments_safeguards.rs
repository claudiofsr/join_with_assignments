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

/// As atribuições de Munkres viram pares de linhas (EFD, NFe) por chave.
#[test]
fn get_vec_from_assignments_correlaciona_linhas_por_chave() -> JoinResult<()> {
    let lista = |v: &[u64]| Some(Series::new("".into(), v));
    let df = df![
        coluna(Left, "chave") => ["A", "B"],
        coluna(Left, "count_lines") => [lista(&[1, 2]), lista(&[3])],
        coluna(Right, "count_lines") => [lista(&[10, 20]), lista(&[30])],
        "Munkres Assignments" => [lista(&[0, 1]), lista(&[0])],
    ]?;
    let correlacoes = get_vec_from_assignments(&df)?;
    let a = correlacoes[0].as_ref().expect("chave A correlacionada");
    let b = correlacoes[1].as_ref().expect("chave B correlacionada");
    assert_eq!(a.len(), 2);
    assert_eq!((a[0].line_efd, a[0].line_nfe), (1, 10));
    assert_eq!((a[1].line_efd, a[1].line_nfe), (2, 20));
    assert_eq!(b.len(), 1);
    assert_eq!((b[0].line_efd, b[0].line_nfe), (3, 30));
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

/// O join interno por chave aplica Munkres e produz a coluna de atribuições.
#[test]
fn join_lazyframes_aplica_munkres_assignments() -> JoinResult<()> {
    let lista = |v: &[f64]| Some(Series::new("".into(), v));
    let lf_a = df![
        coluna(Left, "chave") => ["K"],
        "Valores dos Itens da Nota Fiscal EFD" => [lista(&[1.0, 2.0])],
    ]?
    .lazy();
    let lf_b = df![
        coluna(Right, "chave") => ["K"],
        "Valores dos Itens da Nota Fiscal NFE" => [lista(&[1.0, 2.0])],
    ]?
    .lazy();
    let out = join_lazyframes(lf_a, lf_b)?;
    let asg = out
        .column("Munkres Assignments")?
        .list()?
        .get_as_series(0)
        .unwrap();
    let obtido: Vec<u64> = asg.u64()?.iter().flatten().collect();
    assert_eq!(obtido, vec![0, 1]);
    Ok(())
}
