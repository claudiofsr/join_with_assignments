use super::*;

const CHAVE_A: &str = "35240111111111000191550010000000011000000011";
const CHAVE_B: &str = "35240111222333000181550010000000021000000021";

/// Lançamento mínimo necessário para exercitar as Situações 06a e 06b.
struct Lancamento {
    pa: &'static str,
    tipo_operacao: i32,
    cst: i32,
    natureza: Option<i32>,
    chave: Option<&'static str>,
    cnpj: &'static str,
    num_doc: i64,
    valor: f64,
    valor_total: Option<f64>,
}

fn lazyframe_de(lancamentos: &[Lancamento]) -> JoinResult<LazyFrame> {
    let pa = coluna(Left, "pa");
    let tipo_operacao = coluna(Left, "tipo_operacao");
    let cst = coluna(Left, "cst");
    let natureza = coluna(Left, "natureza");
    let chave_efd = coluna(Left, "chave");
    let chave_nfe = coluna(Right, "chave");
    let registro = coluna(Left, "registro");
    let cnpj_particip = coluna(Left, "cnpj_particip");
    let num_doc = coluna(Left, "num_doc");
    let valor_item = coluna(Left, "valor_item");
    let valor_bc = coluna(Left, "valor_bc");
    let valor_total = coluna(Right, "valor_total");
    let glosar = coluna(Middle, "glosar");

    let n = lancamentos.len();
    let periodos: Vec<&str> = lancamentos.iter().map(|l| l.pa).collect();
    let tipos: Vec<i32> = lancamentos.iter().map(|l| l.tipo_operacao).collect();
    let csts: Vec<i32> = lancamentos.iter().map(|l| l.cst).collect();
    let naturezas: Vec<Option<i32>> = lancamentos.iter().map(|l| l.natureza).collect();
    let chaves: Vec<Option<&str>> = lancamentos.iter().map(|l| l.chave).collect();
    let sem_chave: Vec<Option<&str>> = vec![None; n];
    let registros: Vec<&str> = vec!["C170"; n];
    let cnpjs: Vec<&str> = lancamentos.iter().map(|l| l.cnpj).collect();
    let documentos: Vec<i64> = lancamentos.iter().map(|l| l.num_doc).collect();
    let valores: Vec<f64> = lancamentos.iter().map(|l| l.valor).collect();
    let totais: Vec<Option<f64>> = lancamentos.iter().map(|l| l.valor_total).collect();
    let glosas: Vec<Option<&str>> = vec![None; n];

    let dataframe: DataFrame = df![
        pa => &periodos,
        tipo_operacao => &tipos,
        cst => &csts,
        natureza => &naturezas,
        chave_efd => &chaves,
        chave_nfe => &sem_chave,
        registro => &registros,
        cnpj_particip => &cnpjs,
        num_doc => &documentos,
        valor_item => &valores,
        valor_bc => &valores,
        valor_total => &totais,
        glosar => &glosas,
    ]?;

    let options = StrptimeOptions {
        format: Some("%Y-%-m-%-d".into()),
        strict: false,
        exact: true,
        cache: true,
    };

    Ok(dataframe.lazy().with_column(col(pa).str().to_date(options)))
}

/// Cenário do bug: devolução (saída, CST 49) em janeiro e crédito legítimo
/// (entrada, CST 53) do MESMO fornecedor e Nº de documento em fevereiro;
/// e uma duplicidade genuína (mesmo documento, CST 50, em jan e fev).
fn cenario(chave_a: Option<&'static str>, chave_b: Option<&'static str>) -> Vec<Lancamento> {
    vec![
        Lancamento {
            pa: "2024-01-01",
            tipo_operacao: 2,
            cst: 49,
            natureza: None,
            chave: chave_a,
            cnpj: "11.222.333/0001-81",
            num_doc: 1001,
            valor: 630.38,
            valor_total: None,
        },
        Lancamento {
            pa: "2024-02-01",
            tipo_operacao: 1,
            cst: 53,
            natureza: Some(1),
            chave: chave_a,
            cnpj: "11.222.333/0001-81",
            num_doc: 1001,
            valor: 264.37,
            valor_total: None,
        },
        Lancamento {
            pa: "2024-01-01",
            tipo_operacao: 1,
            cst: 50,
            natureza: Some(1),
            chave: chave_b,
            cnpj: "11.111.111/0001-91",
            num_doc: 1002,
            valor: 100.0,
            valor_total: Some(100.0),
        },
        Lancamento {
            pa: "2024-02-01",
            tipo_operacao: 1,
            cst: 50,
            natureza: Some(1),
            chave: chave_b,
            cnpj: "11.111.111/0001-91",
            num_doc: 1002,
            valor: 100.0,
            valor_total: Some(100.0),
        },
    ]
}

/// Verifica apenas a duplicidade genuína (4ª linha) foi glosada.
fn verificar_apenas_a_duplicidade_genuina(
    lazyframe: LazyFrame,
    grupos: &DataFrame,
) -> JoinResult<()> {
    let glosar = coluna(Middle, "glosar");
    let valor_bc = coluna(Left, "valor_bc");

    let resultado: DataFrame = lazyframe.format_values().collect()?;

    let valores: Vec<Option<f64>> = resultado.column(valor_bc)?.f64()?.iter().collect();
    let mensagens: Vec<Option<&str>> = resultado.column(glosar)?.str()?.iter().collect();

    assert_eq!(
        grupos.height(),
        1,
        "somente o documento de crédito duplicado"
    );
    assert_eq!(
        valores,
        vec![Some(630.38), Some(264.37), Some(100.0), Some(0.0)]
    );
    assert!(
        mensagens[..3].iter().all(Option::is_none),
        "CST 49 (saída) e o crédito CST 53 não podem ser glosados: {mensagens:?}"
    );

    let mensagem = mensagens[3].expect("a duplicidade genuína deve ser glosada");
    assert!(mensagem.starts_with("Situação 06:"), "{mensagem}");
    assert!(mensagem.contains("[01/01/2024, 01/02/2024]"), "{mensagem}");

    Ok(())
}

#[test]
/// `cargo test -- --show-output situacao06b_ignora_lancamentos_fora_das_operacoes_de_credito`
fn situacao06b_ignora_lancamentos_fora_das_operacoes_de_credito() -> JoinResult<()> {
    configure_the_environment();

    let lazyframe = lazyframe_de(&cenario(None, None))?;
    let (lazyframe, grupos) = detectar_situacao06b(lazyframe)?;

    verificar_apenas_a_duplicidade_genuina(lazyframe, &grupos)
}

#[test]
/// `cargo test -- --show-output situacao06a_ignora_lancamentos_fora_das_operacoes_de_credito`
fn situacao06a_ignora_lancamentos_fora_das_operacoes_de_credito() -> JoinResult<()> {
    configure_the_environment();

    let lazyframe = lazyframe_de(&cenario(Some(CHAVE_A), Some(CHAVE_B)))?;
    let (lazyframe, grupos) = detectar_situacao06a(lazyframe)?;

    verificar_apenas_a_duplicidade_genuina(lazyframe, &grupos)
}

#[test]
/// Mesmo documento repetido no MESMO período não é glosado (06a e 06b).
fn situacao06_nao_glosa_documento_repetido_no_mesmo_periodo() -> JoinResult<()> {
    configure_the_environment();

    let repetido = |chave| {
        vec![
            Lancamento {
                pa: "2024-01-01",
                tipo_operacao: 1,
                cst: 50,
                natureza: Some(1),
                chave,
                cnpj: "11.111.111/0001-91",
                num_doc: 1002,
                valor: 50.0,
                valor_total: Some(100.0),
            },
            Lancamento {
                pa: "2024-01-01",
                tipo_operacao: 1,
                cst: 50,
                natureza: Some(1),
                chave,
                cnpj: "11.111.111/0001-91",
                num_doc: 1002,
                valor: 50.0,
                valor_total: Some(100.0),
            },
        ]
    };

    let valor_bc = coluna(Left, "valor_bc");

    let (lf_06a, grupos_06a) = detectar_situacao06a(lazyframe_de(&repetido(Some(CHAVE_A)))?)?;
    let (lf_06b, grupos_06b) = detectar_situacao06b(lazyframe_de(&repetido(None))?)?;

    assert_eq!(grupos_06a.height(), 0);
    assert_eq!(grupos_06b.height(), 0);

    for lazyframe in [lf_06a, lf_06b] {
        let df = lazyframe.collect()?;
        let valores: Vec<Option<f64>> = df.column(valor_bc)?.f64()?.iter().collect();
        assert_eq!(valores, vec![Some(50.0), Some(50.0)]);
    }

    Ok(())
}

#[test]
/// Duplicidade entre dois CRÉDITOS continua sendo glosada somente no período posterior.
fn situacao06b_glosa_credito_em_periodo_posterior() -> JoinResult<()> {
    configure_the_environment();

    let lancamentos: Vec<Lancamento> = cenario(None, None).into_iter().skip(2).collect();
    let (lazyframe, grupos) = detectar_situacao06b(lazyframe_de(&lancamentos)?)?;

    let valor_bc = coluna(Left, "valor_bc");
    let df = lazyframe.collect()?;
    let valores: Vec<Option<f64>> = df.column(valor_bc)?.f64()?.iter().collect();

    assert_eq!(grupos.height(), 1);
    assert_eq!(valores, vec![Some(100.0), Some(0.0)]);

    Ok(())
}
