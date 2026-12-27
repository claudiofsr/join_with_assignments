use super::*;

/// Lançamento mínimo necessário para exercitar as Situações 02, 03 e 07.
struct Linha {
    tipo_operacao: i32,
    cst: i32,
    natureza: i32,
    pa: &'static str,
    pa_inicial: &'static str,
    pa_final: &'static str,
    emissao: &'static str,
    aliq_pis: f64,
    aliq_cof: f64,
    aliquota_zero: bool,
    monofasico: bool,
    ncm: &'static str,
}

const BASE: Linha = Linha {
    tipo_operacao: 1,
    cst: 50,
    natureza: 2,
    pa: "2025-01-01",
    pa_inicial: "2025-01-01",
    pa_final: "2025-01-31",
    emissao: "2025-01-10",
    aliq_pis: 1.65,
    aliq_cof: 7.6,
    aliquota_zero: false,
    monofasico: false,
    ncm: "2106.90.10",
};

fn glosar(
    linhas: &[Linha],
    analisar: fn(LazyFrame) -> JoinResult<LazyFrame>,
) -> JoinResult<Vec<(Option<f64>, Option<String>)>> {
    let tipo_operacao = coluna(Left, "tipo_operacao");
    let cst = coluna(Left, "cst");
    let natureza = coluna(Left, "natureza");
    let pa = coluna(Left, "pa");
    let dia_emissao = coluna(Right, "dia_emissao");
    let data_emissao = coluna(Left, "data_emissao");
    let verificacao = coluna(Middle, "verificacao");
    let cfop = coluna(Right, "cfop");
    let cfop_efd = coluna(Left, "cfop");
    let origem = coluna(Right, "origem");
    let regime = coluna(Right, "regime_tributario");
    let aliq_pis = coluna(Right, "aliq_pis");
    let aliq_cof = coluna(Right, "aliq_cof");
    let valor_bc = coluna(Left, "valor_bc");
    let glosar = coluna(Middle, "glosar");
    let ncm = coluna(Left, "ncm");

    let n = linhas.len();
    let ncms: Vec<&str> = linhas.iter().map(|l| l.ncm).collect();
    let tipos: Vec<i32> = linhas.iter().map(|l| l.tipo_operacao).collect();
    let csts: Vec<i32> = linhas.iter().map(|l| l.cst).collect();
    let naturezas: Vec<i32> = linhas.iter().map(|l| l.natureza).collect();
    let periodos: Vec<&str> = linhas.iter().map(|l| l.pa).collect();
    let iniciais: Vec<&str> = linhas.iter().map(|l| l.pa_inicial).collect();
    let finais: Vec<&str> = linhas.iter().map(|l| l.pa_final).collect();
    let emissoes: Vec<&str> = linhas.iter().map(|l| l.emissao).collect();
    let pis: Vec<f64> = linhas.iter().map(|l| l.aliq_pis).collect();
    let cof: Vec<f64> = linhas.iter().map(|l| l.aliq_cof).collect();
    let ncm_nfe = coluna(Right, "ncm");
    let descricao_nfe = coluna(Right, "descricao_mercadoria");
    // O documento enquadra o item na Alíquota Zero (livro) ou não (móvel).
    let ncms_nfe: Vec<&str> = linhas
        .iter()
        .map(|l| {
            if l.aliquota_zero {
                "4901.99.00"
            } else {
                "9403.60.00"
            }
        })
        .collect();
    let mono: Vec<Option<&str>> = linhas
        .iter()
        .map(|l| {
            l.monofasico
                .then_some("NCM 2: Incidência Monofásica - Lei de teste.")
        })
        .collect();
    let verificacoes: Vec<&str> = vec!["Valores iguais"; n];
    let cfops: Vec<i32> = vec![5102; n];
    let origens: Vec<&str> = vec!["NFe"; n];
    let regimes: Vec<i32> = vec![3; n];
    let valores: Vec<f64> = vec![100.0; n];
    let glosas: Vec<Option<&str>> = vec![None; n];

    let dataframe: DataFrame = df![
        tipo_operacao => &tipos,
        cst => &csts,
        natureza => &naturezas,
        pa => &periodos,
        PERIODO_DE_APURACAO_INICIAL => &iniciais,
        PERIODO_DE_APURACAO_FINAL => &finais,
        dia_emissao => &emissoes,
        data_emissao => &emissoes,
        verificacao => &verificacoes,
        cfop => &cfops,
        cfop_efd => &cfops,
        origem => &origens,
        regime => &regimes,
        aliq_pis => &pis,
        aliq_cof => &cof,
        ncm_nfe => &ncms_nfe,
        descricao_nfe => vec!["LIVRO"; n],
        INCIDENCIA_MONOFASICA => &mono,
        ncm => &ncms,
        valor_bc => &valores,
        glosar => &glosas,
    ]?;

    let options = StrptimeOptions {
        format: Some("%Y-%m-%d".into()),
        strict: false,
        exact: true,
        cache: true,
    };

    let lazyframe: LazyFrame = dataframe.lazy().with_columns([
        col(pa).str().to_date(options.clone()),
        col(PERIODO_DE_APURACAO_INICIAL)
            .str()
            .to_date(options.clone()),
        col(PERIODO_DE_APURACAO_FINAL)
            .str()
            .to_date(options.clone()),
        col(dia_emissao).str().to_date(options.clone()),
        col(data_emissao).str().to_date(options),
    ]);

    let resultado: DataFrame = analisar(lazyframe)?.collect()?;

    let bases = resultado.column(valor_bc)?.f64()?.iter();
    let mensagens = resultado.column(glosar)?.str()?.iter();

    Ok(bases
        .zip(mensagens)
        .map(|(base, mensagem)| (base, mensagem.map(str::to_owned)))
        .collect())
}

fn assert_glosas(resultado: &[(Option<f64>, Option<String>)], prefixo: &str, esperado: &[bool]) {
    assert_eq!(resultado.len(), esperado.len());

    for (indice, ((base, mensagem), glosada)) in resultado.iter().zip(esperado).enumerate() {
        if *glosada {
            assert_eq!(*base, Some(0.0), "linha {indice}: base deve ser zerada");
            let texto = mensagem.as_deref().unwrap_or_default();
            assert!(texto.starts_with(prefixo), "linha {indice}: {texto}");
        } else {
            assert_eq!(*base, Some(100.0), "linha {indice}: não deve ser glosada");
            assert!(mensagem.is_none(), "linha {indice}: {mensagem:?}");
        }
    }
}

#[test]
fn situacao02_concentra_o_credito_extemporaneo_e_a_prescricao() -> JoinResult<()> {
    configure_the_environment();

    let linhas = [
        // 0: emissão anterior à janela do Período de Apuração
        Linha {
            emissao: "2024-12-10",
            ..BASE
        },
        // 1: emissão posterior à janela
        Linha {
            emissao: "2025-02-10",
            ..BASE
        },
        // 2: crédito do próprio período
        BASE,
        // 3: operação em nov/2018; prazo até 01/12/2023; PA jan/2024: prescrito
        Linha {
            pa: "2024-01-01",
            pa_inicial: "2024-01-01",
            pa_final: "2024-01-31",
            emissao: "2018-11-20",
            ..BASE
        },
        // 4: operação antiga, mas CST 49 (saída): não é operação de crédito
        Linha {
            tipo_operacao: 2,
            cst: 49,
            emissao: "2010-01-01",
            ..BASE
        },
    ];

    let resultado = glosar(&linhas, glosar_extemporaneo)?;

    assert_glosas(
        &resultado,
        "Situação 02:",
        &[true, true, false, true, false],
    );

    let prescricao = |indice: usize| {
        resultado[indice]
            .1
            .as_deref()
            .is_some_and(|m| m.contains("Direito prescrito"))
    };
    assert!(
        !prescricao(0),
        "extemporâneo dentro do prazo não é prescrito"
    );
    assert!(
        prescricao(3),
        "crédito de mais de 5 anos deve citar a prescrição"
    );

    Ok(())
}

#[test]
fn situacao03_aliquota_zero_e_reducao_da_lc_224_conforme_o_periodo_de_apuracao() -> JoinResult<()> {
    configure_the_environment();

    let linhas = [
        // 0: alíquotas zero
        Linha {
            aliq_pis: 0.0,
            aliq_cof: 0.0,
            aliquota_zero: true,
            ..BASE
        },
        // 1: 10% da alíquota padrão a partir de abril/2026
        Linha {
            pa: "2026-04-01",
            aliq_pis: 0.165,
            aliq_cof: 0.76,
            aliquota_zero: true,
            ..BASE
        },
        // 2: as mesmas alíquotas antes de abril/2026 não caracterizam a redução da LC 224/2025
        Linha {
            pa: "2026-03-01",
            aliq_pis: 0.165,
            aliq_cof: 0.76,
            aliquota_zero: true,
            ..BASE
        },
        // 3: alíquota zero, mas CST 49 (saída)
        Linha {
            tipo_operacao: 2,
            cst: 49,
            aliq_pis: 0.0,
            aliq_cof: 0.0,
            aliquota_zero: true,
            ..BASE
        },
        // 4: NCM fora do regime de alíquota zero
        Linha {
            aliq_pis: 0.0,
            aliq_cof: 0.0,
            ..BASE
        },
    ];

    let resultado = glosar(&linhas, analisar_situacao03)?;

    assert_glosas(
        &resultado,
        "Situação 03:",
        &[true, true, false, false, false],
    );
    assert!(
        resultado[0]
            .1
            .as_deref()
            .is_some_and(|m| m.contains("iguais a Zero"))
    );
    assert!(
        resultado[1]
            .1
            .as_deref()
            .is_some_and(|m| m.contains("LC 224/2025"))
    );

    Ok(())
}

#[test]
fn situacao07_monofasico_para_revenda_independe_da_aliquota_da_nfe() -> JoinResult<()> {
    configure_the_environment();

    let linhas = [
        // 0: revenda (natureza 01) de monofásico com alíquotas normais do fabricante
        Linha {
            natureza: 1,
            monofasico: true,
            ..BASE
        },
        // 1: monofásico, mas insumo (natureza 02): sem glosa
        Linha {
            natureza: 2,
            monofasico: true,
            ..BASE
        },
        // 2: CST 49 (saída): não é operação de crédito
        Linha {
            tipo_operacao: 2,
            cst: 49,
            natureza: 1,
            monofasico: true,
            ..BASE
        },
        // 3: revenda de bem sem incidência monofásica
        Linha {
            natureza: 1,
            ..BASE
        },
        // 4: motocicleta (NCM 8711): substituição tributária (art. 15), tratada na Situação 14
        Linha {
            natureza: 1,
            monofasico: true,
            ncm: "8711.60.00",
            ..BASE
        },
    ];

    let resultado = glosar(&linhas, analisar_situacao07)?;

    assert_glosas(
        &resultado,
        "Situação 07:",
        &[true, false, false, false, false],
    );
    assert!(
        resultado[0]
            .1
            .as_deref()
            .is_some_and(|m| m.contains("monofásica"))
    );

    Ok(())
}

#[test]
fn situacoes_03_e_07_nao_se_sobrepoem() -> JoinResult<()> {
    configure_the_environment();

    // Revenda de monofásico com alíquota zero no documento: somente a Situação 07 glosa.
    let monofasico_com_aliquota_zero = Linha {
        natureza: 1,
        monofasico: true,
        aliquota_zero: true,
        aliq_pis: 0.0,
        aliq_cof: 0.0,
        ..BASE
    };
    // Insumo com alíquota zero: somente a Situação 03 glosa.
    let insumo_com_aliquota_zero = Linha {
        aliquota_zero: true,
        aliq_pis: 0.0,
        aliq_cof: 0.0,
        ..BASE
    };
    // Motocicleta (substituição tributária): somente a Situação 14 glosa.
    let motocicleta_com_aliquota_zero = Linha {
        natureza: 1,
        monofasico: true,
        aliquota_zero: true,
        aliq_pis: 0.0,
        aliq_cof: 0.0,
        ncm: "8711.60.00",
        ..BASE
    };
    let linhas = [
        monofasico_com_aliquota_zero,
        insumo_com_aliquota_zero,
        motocicleta_com_aliquota_zero,
    ];

    assert_glosas(
        &glosar(&linhas, analisar_situacao03)?,
        "Situação 03:",
        &[false, true, false],
    );
    assert_glosas(
        &glosar(&linhas, analisar_situacao07)?,
        "Situação 07:",
        &[true, false, false],
    );

    Ok(())
}
