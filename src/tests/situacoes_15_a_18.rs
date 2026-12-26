use super::*;

/// Aplica `analisar` e devolve as bases de cálculo resultantes.
fn bases(df: DataFrame, analisar: fn(LazyFrame) -> JoinResult<LazyFrame>) -> JoinResult<Vec<f64>> {
    let resultado = analisar(df.lazy())?.collect()?;
    let coluna_bc = resultado.column(coluna(Left, "valor_bc"))?;
    Ok(coluna_bc.f64()?.iter().flatten().collect())
}

/// Operações de crédito com base 100,00 e as colunas de entrada informadas.
fn entradas(csts: &[i32], naturezas: &[i32], cfops: &[i32]) -> JoinResult<DataFrame> {
    let n = csts.len();
    Ok(df![
        coluna(Left, "tipo_operacao") => vec![1i32; n],
        coluna(Left, "cst") => csts.to_vec(),
        coluna(Left, "natureza") => naturezas.to_vec(),
        coluna(Left, "cfop") => cfops.to_vec(),
        coluna(Left, "valor_bc") => vec![100.0f64; n],
        coluna(Middle, "glosar") => vec![None::<&str>; n],
    ]?)
}

#[test]
fn situacoes15_e_16_glosam_pelo_cfop_de_entrada() -> JoinResult<()> {
    // Transferências, saídas sem aquisição onerosa (bonificação, retornos,
    // armazenagem) e aquisições (compra e industrialização efetuada por outra empresa).
    let cfops = [
        1152, 2409, 1910, 2917, 1902, 2925, 1554, 1664, 1414, 1102, 1124,
    ];
    let n = cfops.len();
    let df = entradas(&vec![50; n], &vec![1; n], &cfops)?;
    let base_apos = |glosadas: std::ops::Range<usize>| -> Vec<f64> {
        (0..n)
            .map(|i| if glosadas.contains(&i) { 0.0 } else { 100.0 })
            .collect()
    };

    assert_eq!(bases(df.clone(), analisar_situacao15)?, base_apos(0..2));
    assert_eq!(bases(df, analisar_situacao16)?, base_apos(2..9));
    Ok(())
}

#[test]
fn situacao17_glosa_pessoa_fisica_sem_alcancar_presumido_e_devolucao() -> JoinResult<()> {
    let mut df = entradas(&[50, 60, 50, 50], &[2, 2, 12, 2], &[1102; 4])?;
    let cpf = Some("000.000.000-00");
    df.with_column(Column::new(
        coluna(Left, "cpf_particip").into(),
        [cpf, cpf, cpf, None],
    ))?;
    df.with_column(Column::new(
        coluna(Left, "cnpj_particip").into(),
        [None::<&str>; 4],
    ))?;

    assert_eq!(
        bases(df, analisar_situacao17)?,
        vec![0.0, 100.0, 100.0, 100.0]
    );
    Ok(())
}

#[test]
fn situacao18_sinaliza_sem_alterar_a_base() -> JoinResult<()> {
    let df = entradas(&[53, 50], &[1, 1], &[1102; 2])?;
    let resultado = analisar_situacao18(df.lazy())?.collect()?;
    let mensagens = resultado.column(coluna(Middle, "glosar"))?.str()?;

    assert!(
        mensagens
            .get(0)
            .is_some_and(|m| m.starts_with("Situação 18:"))
    );
    assert_eq!(mensagens.get(1), None);
    let base = resultado.column(coluna(Left, "valor_bc"))?.f64()?;
    assert_eq!(base.get(0), Some(100.0));
    Ok(())
}

/// Converte para data as colunas de texto informadas.
fn com_datas(df: DataFrame, colunas: &[&str]) -> JoinResult<LazyFrame> {
    let datas: Vec<Expr> = colunas
        .iter()
        .map(|nome| col(*nome).str().to_date(StrptimeOptions::default()))
        .collect();
    Ok(df.lazy().with_columns(datas))
}

#[test]
fn situacao02_usa_a_data_da_efd_quando_nao_ha_nfe() -> JoinResult<()> {
    let data_emissao = coluna(Left, "data_emissao");
    let dia_emissao = coluna(Right, "dia_emissao");
    let pa = coluna(Left, "pa");

    let mut df = entradas(&[50; 3], &[2, 9, 2], &[1102; 3])?;
    for (nome, valores) in [
        (pa, ["2025-06-01"; 3]),
        (PERIODO_DE_APURACAO_INICIAL, ["2025-01-01"; 3]),
        (PERIODO_DE_APURACAO_FINAL, ["2025-12-31"; 3]),
        // Documento antigo; depreciação; documento dentro da tolerância.
        (data_emissao, ["2025-01-10", "2019-01-10", "2025-04-10"]),
    ] {
        df.with_column(Column::new(nome.into(), valores))?;
    }
    df.with_column(Column::new(dia_emissao.into(), [None::<&str>; 3]))?;

    let datas = [
        pa,
        PERIODO_DE_APURACAO_INICIAL,
        PERIODO_DE_APURACAO_FINAL,
        data_emissao,
        dia_emissao,
    ];
    let df = com_datas(df, &datas)?.collect()?;

    assert_eq!(bases(df, glosar_extemporaneo)?, vec![0.0, 100.0, 100.0]);
    Ok(())
}

#[test]
fn situacao07_glosa_revenda_de_monofasico_sem_nfe() -> JoinResult<()> {
    let mut df = entradas(&[50, 50], &[1, 2], &[1102; 2])?;
    df.with_column(Column::new(
        INCIDENCIA_MONOFASICA.into(),
        ["Incidência Monofásica"; 2],
    ))?;
    df.with_column(Column::new(coluna(Left, "ncm").into(), ["3303.00.10"; 2]))?;

    assert_eq!(bases(df, analisar_situacao07)?, vec![0.0, 100.0]);
    Ok(())
}

#[test]
fn situacao03_alcanca_aliquota_zero_sem_documento_pareado() -> JoinResult<()> {
    let n = 2;
    let mut df = entradas(&[50, 60], &[1, 1], &[1102; 2])?;
    for nome in [
        coluna(Middle, "verificacao"),
        coluna(Right, "origem"),
        coluna(Right, "regime_tributario"),
        coluna(Right, "cfop"),
        coluna(Right, "aliq_pis"),
        coluna(Right, "aliq_cof"),
        INCIDENCIA_MONOFASICA,
    ] {
        df.with_column(Column::full_null(nome.into(), n, &DataType::Null))?;
    }
    let df = df
        .lazy()
        .with_columns([
            col(coluna(Right, "origem")).cast(DataType::String),
            col(coluna(Right, "regime_tributario")).cast(DataType::Int64),
            col(coluna(Right, "cfop")).cast(DataType::Int64),
            col(coluna(Right, "aliq_pis")).cast(DataType::Float64),
            col(coluna(Right, "aliq_cof")).cast(DataType::Float64),
            lit("2025-01-01")
                .str()
                .to_date(StrptimeOptions::default())
                .alias(coluna(Left, "pa")),
            lit("Alíquota Zero").alias(ALIQUOTA_ZERO),
            lit("1006.30.21").alias(coluna(Left, "ncm")),
        ])
        .collect()?;

    assert_eq!(
        bases(df.clone(), |lf| analisar_situacao03(lf, true))?,
        vec![0.0, 100.0]
    );
    assert_eq!(
        bases(df, |lf| analisar_situacao03(lf, false))?,
        vec![100.0, 100.0]
    );
    Ok(())
}
