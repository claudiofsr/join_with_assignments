use super::*;

/// CNPJ fictício do estabelecimento declarante.
const CNPJ_DECLARANTE: &str = "11.111.111/0001-91";
/// CNPJ fictício de terceiro.
const CNPJ_TERCEIRO: &str = "11.222.333/0001-81";

/// Lançamento mínimo necessário para exercitar as Situações 13 e 14.
struct Linha {
    tipo_operacao: i32,
    cst: i32,
    natureza: Option<i32>,
    cnpj_particip: Option<&'static str>,
    participante_na_nfe: Option<&'static str>,
    num_doc: Option<u64>,
    ncm: Option<&'static str>,
}

/// Entrada, CST 50, natureza 01 (revenda), de terceiro, sem NCM sensível.
const BASE: Linha = Linha {
    tipo_operacao: 1,
    cst: 50,
    natureza: Some(1),
    cnpj_particip: Some(CNPJ_TERCEIRO),
    participante_na_nfe: None,
    num_doc: None,
    ncm: Some("9403.50.00"),
};

/// Aplica `analisar` e devolve, por linha, o novo valor da base de cálculo
/// e a mensagem de glosa.
fn glosar(
    linhas: &[Linha],
    analisar: fn(LazyFrame) -> JoinResult<LazyFrame>,
) -> JoinResult<Vec<(Option<f64>, Option<String>)>> {
    let tipo_operacao = coluna(Left, "tipo_operacao");
    let cst = coluna(Left, "cst");
    let natureza = coluna(Left, "natureza");
    let contribuinte_cnpj = coluna(Left, "contribuinte_cnpj");
    let cnpj_particip = coluna(Left, "cnpj_particip");
    let ncm = coluna(Left, "ncm");
    let cfop = coluna(Left, "cfop");
    let participante_nfe = coluna(Right, "participante_cnpj");
    let num_doc = coluna(Left, "num_doc");
    let valor_bc = coluna(Left, "valor_bc");
    let glosar = coluna(Middle, "glosar");

    let n = linhas.len();
    let tipos: Vec<i32> = linhas.iter().map(|l| l.tipo_operacao).collect();
    let csts: Vec<i32> = linhas.iter().map(|l| l.cst).collect();
    let naturezas: Vec<Option<i32>> = linhas.iter().map(|l| l.natureza).collect();
    let declarantes: Vec<&str> = vec![CNPJ_DECLARANTE; n];
    let participantes: Vec<Option<&str>> = linhas.iter().map(|l| l.cnpj_particip).collect();
    let num_docs: Vec<Option<u64>> = linhas.iter().map(|l| l.num_doc).collect();
    let ncms: Vec<Option<&str>> = linhas.iter().map(|l| l.ncm).collect();
    let valores: Vec<f64> = vec![100.0; n];
    let glosas: Vec<Option<&str>> = vec![None; n];
    let cfops: Vec<i32> = vec![1102; n];
    let na_nfe: Vec<Option<&str>> = linhas.iter().map(|l| l.participante_na_nfe).collect();

    let dataframe: DataFrame = df![
        tipo_operacao => &tipos,
        cst => &csts,
        natureza => &naturezas,
        contribuinte_cnpj => &declarantes,
        cnpj_particip => &participantes,
        num_doc => num_docs,
        ncm => &ncms,
        cfop => &cfops,
        participante_nfe => &na_nfe,
        valor_bc => &valores,
        glosar => &glosas,
    ]?;

    let resultado: DataFrame = analisar(dataframe.lazy())?.collect()?;

    let bases = resultado.column(valor_bc)?.f64()?.iter();
    let mensagens = resultado.column(glosar)?.str()?.iter();

    Ok(bases
        .zip(mensagens)
        .map(|(base, mensagem)| (base, mensagem.map(str::to_owned)))
        .collect())
}

/// Verifica, linha a linha, se houve glosa (base zerada e mensagem iniciada por `prefixo`).
fn assert_glosas(resultado: &[(Option<f64>, Option<String>)], prefixo: &str, esperado: &[bool]) {
    assert_eq!(resultado.len(), esperado.len());

    for (indice, ((base, mensagem), glosada)) in resultado.iter().zip(esperado).enumerate() {
        if *glosada {
            assert_eq!(*base, Some(0.0), "linha {indice}: base deve ser zerada");
            let mensagem = mensagem.as_deref().unwrap_or_default();
            assert!(mensagem.starts_with(prefixo), "linha {indice}: {mensagem}");
        } else {
            assert_eq!(*base, Some(100.0), "linha {indice}: não deve ser glosada");
            assert!(mensagem.is_none(), "linha {indice}: {mensagem:?}");
        }
    }
}

#[test]
fn situacao13_glosa_credito_quando_participante_e_o_proprio_contribuinte() -> JoinResult<()> {
    configure_the_environment();

    let linhas = [
        // 0: crédito com o próprio CNPJ como participante
        Linha {
            cnpj_particip: Some(CNPJ_DECLARANTE),
            ..BASE
        },
        // 1: mesmo CNPJ sem pontuação
        Linha {
            cnpj_particip: Some("11111111000191"),
            ..BASE
        },
        // 2: participante é terceiro
        BASE,
        // 3: participante ausente
        Linha {
            cnpj_particip: None,
            ..BASE
        },
        // 4: saída CST 49 (não é operação de crédito)
        Linha {
            tipo_operacao: 2,
            cst: 49,
            natureza: None,
            cnpj_particip: Some(CNPJ_DECLARANTE),
            num_doc: None,
            ..BASE
        },
        // 5: outro estabelecimento da mesma pessoa jurídica
        Linha {
            cnpj_particip: Some("11.111.111/0002-72"),
            ..BASE
        },
        // 6: devolução de vendas
        Linha {
            natureza: Some(12),
            cnpj_particip: Some(CNPJ_DECLARANTE),
            ..BASE
        },
        // 7: a NFe identifica um terceiro
        Linha {
            cnpj_particip: Some(CNPJ_DECLARANTE),
            participante_na_nfe: Some(CNPJ_TERCEIRO),
            ..BASE
        },
        // 8: próprio contribuinte, mas com número de documento
        Linha {
            cnpj_particip: Some(CNPJ_DECLARANTE),
            num_doc: Some(10),
            ..BASE
        },
    ];

    let resultado = glosar(&linhas, analisar_situacao13)?;

    assert_glosas(
        &resultado,
        "Situação 13:",
        &[true, true, false, false, false, true, false, false, false],
    );

    Ok(())
}

#[test]
fn situacao14_glosa_revenda_de_cigarros_e_motocicletas() -> JoinResult<()> {
    configure_the_environment();

    let linhas = [
        // 0: cigarros
        Linha {
            ncm: Some("2402.20.00"),
            ..BASE
        },
        // 1: motocicletas
        Linha {
            ncm: Some("8711.60.00"),
            ..BASE
        },
        // 2: NCM sem pontuação
        Linha {
            ncm: Some("24022000"),
            ..BASE
        },
        // 3: NCM não sujeito à substituição tributária
        BASE,
        // 4: não é aquisição para revenda (natureza 02)
        Linha {
            natureza: Some(2),
            ncm: Some("2402.20.00"),
            ..BASE
        },
        // 5: saída CST 49 (não é operação de crédito)
        Linha {
            tipo_operacao: 2,
            cst: 49,
            natureza: None,
            ncm: Some("2402.20.00"),
            ..BASE
        },
        // 6: NCM ausente
        Linha { ncm: None, ..BASE },
        // 7: posição parecida, mas diferente (2403)
        Linha {
            ncm: Some("2403.19.00"),
            ..BASE
        },
    ];

    let resultado = glosar(&linhas, analisar_situacao14)?;

    assert_glosas(
        &resultado,
        "Situação 14:",
        &[true, true, true, false, false, false, false, false],
    );

    Ok(())
}

/// Regressão: depreciação e estoque de abertura não têm número de documento por natureza.
#[test]
fn situacao13_preserva_naturezas_sem_documento() -> JoinResult<()> {
    configure_the_environment();

    let naturezas = [2i32, 9, 10, 11, 18];
    let n = naturezas.len();
    let valor_bc = coluna(Left, "valor_bc");

    let dataframe: DataFrame = df![
        coluna(Left, "tipo_operacao") => vec![1i32; n],
        coluna(Left, "cst") => vec![50i32; n],
        coluna(Left, "natureza") => naturezas.to_vec(),
        coluna(Left, "cfop") => vec![None::<i32>; n],
        coluna(Left, "num_doc") => vec![None::<i64>; n],
        coluna(Left, "contribuinte_cnpj") => vec!["11.222.333/0001-81"; n],
        coluna(Left, "cnpj_particip") => vec!["11.222.333/0002-62"; n],
        coluna(Right, "participante_cnpj") => vec![None::<&str>; n],
        valor_bc => vec![100.0f64; n],
        coluna(Middle, "glosar") => vec![None::<&str>; n],
    ]?;

    let resultado: DataFrame = analisar_situacao13(dataframe.lazy())?.collect()?;

    let bases: Vec<Option<f64>> = resultado.column(valor_bc)?.f64()?.iter().collect();
    assert_eq!(
        bases,
        vec![
            Some(0.0),
            Some(100.0),
            Some(100.0),
            Some(100.0),
            Some(100.0)
        ]
    );
    Ok(())
}
