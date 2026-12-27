use super::*;

/// DataFrame mínimo de operações de crédito com base de cálculo 100,00 por linha.
fn base_de_credito(tipos: &[i32], csts: &[i32]) -> JoinResult<DataFrame> {
    let n = tipos.len();
    Ok(df![
        coluna(Left, "tipo_operacao") => tipos.to_vec(),
        coluna(Left, "cst") => csts.to_vec(),
        coluna(Left, "natureza") => vec![2i32; n],
        coluna(Left, "valor_bc") => vec![100.0f64; n],
        coluna(Middle, "glosar") => vec![None::<&str>; n],
    ]?)
}

type BasesMsgs = (Vec<Option<f64>>, Vec<Option<String>>);

fn bases_e_mensagens(df: &DataFrame) -> JoinResult<BasesMsgs> {
    let bases = df.column(coluna(Left, "valor_bc"))?.f64()?.iter().collect();
    let mensagens = df
        .column(coluna(Middle, "glosar"))?
        .str()?
        .iter()
        .map(|opt| opt.map(str::to_owned))
        .collect();
    Ok((bases, mensagens))
}

/// Situação 01: documento cancelado não sustenta crédito; saída CST 49 não é operação de crédito.
#[test]
fn situacao01_glosa_documento_cancelado() -> JoinResult<()> {
    let df = base_de_credito(&[1, 1, 1, 1, 2], &[50, 50, 50, 50, 49])?;
    let df = df.hstack(&[Column::new(
        coluna(Right, "cancelada").into(),
        [Some("Sim"), Some("SIM"), Some("Não"), None, Some("Sim")],
    )])?;
    let resultado = analisar_situacao01(df.lazy())?.collect()?;
    let (bases, mensagens) = bases_e_mensagens(&resultado)?;
    assert_eq!(
        bases,
        vec![Some(0.0), Some(0.0), Some(100.0), Some(100.0), Some(100.0)]
    );
    assert!(
        mensagens[0]
            .as_deref()
            .is_some_and(|m| m.starts_with("Situação 01:"))
    );
    assert!(
        mensagens[4].is_none(),
        "saída CST 49 não é operação de crédito"
    );
    Ok(())
}

/// Situação 09: propaganda e marketing não são insumos, seja na descrição, seja na conta contábil.
#[test]
fn situacao09_glosa_marketing_e_preserva_insumos() -> JoinResult<()> {
    let descricoes = [
        "SERVICO DE MARKETING DIGITAL",
        "MKT INSTITUCIONAL",
        "PROPAGANDA EM RADIO",
        "VEICULACAO DE ANUNCIOS",
        "MATERIA PRIMA",
        "EMBALAGEM DE PRODUTO",
        "SERVICO DIVERSO",
    ];
    let contas = [
        "CUSTO",
        "CUSTO",
        "CUSTO",
        "CUSTO",
        "CUSTO",
        "CUSTO",
        "DESPESA COM MARKETING",
    ];
    let df = base_de_credito(&[1; 7], &[50; 7])?;
    let df = df.hstack(&[
        Column::new(coluna(Left, "item_desc").into(), descricoes),
        Column::new(coluna(Left, "contabil").into(), contas),
    ])?;
    let resultado = analisar_situacao09(df.lazy())?.collect()?;
    let (bases, _) = bases_e_mensagens(&resultado)?;
    assert_eq!(
        bases,
        vec![
            Some(0.0),
            Some(0.0),
            Some(0.0),
            Some(0.0),
            Some(100.0),
            Some(100.0),
            Some(0.0)
        ]
    );
    Ok(())
}

/// Situação 08: frete sobre venda em transferência entre estabelecimentos não gera crédito.
#[test]
fn situacao08_glosa_frete_de_transferencia_entre_estabelecimentos() -> JoinResult<()> {
    let df = base_de_credito(&[1; 4], &[50; 4])?;
    let df = df.hstack(&[
        Column::new(
            coluna(Left, "contabil").into(),
            [
                "FRETE SOBRE VENDA",
                "FRETE SOBRE VENDA",
                "FRETE DE INSUMOS",
                "FRETE SOBRE VENDA",
            ],
        ),
        Column::new(
            "CNPJ Base do Remetente".into(),
            [
                Some("11.111.111"),
                Some("22.222.222"),
                Some("11.111.111"),
                None,
            ],
        ),
        Column::new("CNPJ Base do Destinatário".into(), [Some("11.111.111"); 4]),
    ])?;
    let resultado = analisar_situacao08(df.lazy())?.collect()?;
    let (bases, _) = bases_e_mensagens(&resultado)?;
    assert_eq!(
        bases,
        vec![Some(0.0), Some(100.0), Some(100.0), Some(100.0)]
    );
    Ok(())
}

/// Armazenagem e industrialização por encomenda são insumos: ficam fora das glosas.
#[test]
fn cfop_de_insumos_preserva_armazenagem_e_industrializacao() -> JoinResult<()> {
    let cfop = coluna(Right, "cfop");
    let df = df![cfop => [Some(5905i32), Some(1124), Some(5102), None]]?;
    let resultado = df
        .lazy()
        .select([expr_cfop_de_insumos(cfop)?.alias("insumo")])
        .collect()?;
    let obtido: Vec<Option<bool>> = resultado.column("insumo")?.bool()?.iter().collect();
    assert_eq!(
        obtido,
        vec![Some(true), Some(true), Some(false), Some(false)]
    );
    Ok(())
}

/// Situação 04: frete suportado pelo remetente não integra a base do crédito do adquirente.
#[test]
fn situacao04_glosa_frete_suportado_pelo_remetente() -> JoinResult<()> {
    let df = df![
        coluna(Left, "tipo_operacao") => [1i32; 3],
        coluna(Left, "cst") => [50i32; 3],
        coluna(Left, "natureza") => [2i32; 3],
        coluna(Left, "valor_bc") => [1100.0f64; 3],
        coluna(Left, "valor_item") => [1000.0f64; 3],
        coluna(Right, "valor_item") => [1100.0f64; 3],
        coluna(Right, "regime_tributario") => [3i32; 3],
        coluna(Right, "tomador_papel1") => ["Remetente", "Destinatário", "Remetente"],
        coluna(Right, "tomador_papel2") => [None::<&str>; 3],
        "CNPJ Base do Contribuinte" => ["11.111.111"; 3],
        "CNPJ Base do Destinatário" => ["11.111.111"; 3],
        "CNPJ Base do Remetente" => ["22.222.222", "22.222.222", "11.111.111"],
        "Valor Total de Documentos Vinculados" => [100.0f64; 3],
        coluna(Middle, "glosar") => [None::<&str>; 3],
    ]?;
    let resultado = analisar_situacao04(df.lazy())?.collect()?;
    let (bases, mensagens) = bases_e_mensagens(&resultado)?;
    // Compra com frete do remetente: base reduzida ao valor do bem.
    // Frete do próprio adquirente e transferência: crédito preservado.
    assert_eq!(bases, vec![Some(1000.0), Some(1100.0), Some(1100.0)]);
    assert!(
        mensagens[0]
            .as_deref()
            .is_some_and(|m| m.starts_with("Situação 04:"))
    );
    Ok(())
}

/// O helper de glosa concatena a mensagem anterior e altera somente as linhas da condição.
#[test]
fn aplicar_situacao_preserva_mensagem_anterior_e_demais_linhas() -> JoinResult<()> {
    let glosar = coluna(Middle, "glosar");
    let valor_bc = coluna(Left, "valor_bc");
    let df = df![
        "flag" => [true, false, false],
        valor_bc => [10.0f64, 20.0, 30.0],
        glosar => [Some("Situação 01 &"), Some(""), None],
    ]?;
    let mensagem = concat_str([col(glosar), lit("Situação 02:"), lit("&")], " ", true);
    let resultado = aplicar_situacao(df.lazy(), col("flag"), mensagem, lit(0))?
        .format_values()
        .collect()?;
    let (bases, mensagens) = bases_e_mensagens(&resultado)?;
    assert_eq!(bases, vec![Some(0.0), Some(20.0), Some(30.0)]);
    assert_eq!(
        mensagens,
        vec![
            Some("Situação 01 & Situação 02:".to_string()),
            Some(String::new()),
            None
        ]
    );
    Ok(())
}

#[test]
fn literais_de_mensagem_tem_no_maximo_75_caracteres() {
    let fonte = include_str!("../../glosa/glosar_base_de_calculo.rs");

    let longas: Vec<(usize, &str)> = fonte
        .lines()
        .enumerate()
        .filter(|(_, linha)| linha.trim_start().starts_with('"') || linha.contains("lit(\""))
        .filter_map(|(numero, linha)| {
            let inicio = linha.find('"')? + 1;
            let fim = linha.rfind('"')?;
            linha.get(inicio..fim).map(|texto| (numero + 1, texto))
        })
        .filter(|(_, texto)| texto.chars().count() > 75)
        .collect();

    assert!(longas.is_empty(), "literais longos: {longas:#?}");
}

/// Regressão: mercadoria para revenda cuja descrição cita a palavra não é despesa vedada.
#[test]
fn situacoes_09_e_11_preservam_revenda_e_devolucao() -> JoinResult<()> {
    let descricoes = ["LIVRO DE MARKETING", "LIVRO SOBRE PLANO DE SAUDE"];

    for natureza in [1i32, 12] {
        let mut df = base_de_credito(&[1; 2], &[50; 2])?;
        df.with_column(Column::new(coluna(Left, "natureza").into(), [natureza; 2]))?;
        let df = df.hstack(&[
            Column::new(coluna(Left, "item_desc").into(), descricoes),
            Column::new(coluna(Left, "contabil").into(), ["CUSTO"; 2]),
        ])?;

        let lazyframe = analisar_situacao11(analisar_situacao09(df.lazy())?)?;
        let (bases, _) = bases_e_mensagens(&lazyframe.collect()?)?;
        assert_eq!(bases, vec![Some(100.0); 2], "natureza {natureza}");
    }
    Ok(())
}
