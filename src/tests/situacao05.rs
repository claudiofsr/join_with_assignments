//! Testes didáticos da Situação 05 (ICMS, ICMS-ST e IPI na base de cálculo do crédito).
//!
//! Todos os dados são fictícios. Para acompanhar o raciocínio da glosa:
//!
//! ```text
//! cargo test -- --show-output tests_situacao05
//! cargo test -- --show-output situacao05_valores_tipicos
//! ```

use super::*;

const GLOSA_DO_FRETE: &str = "Situação 04: frete excluído &";

/// Uma linha fictícia da EFD pareada com a NFe e o resultado esperado.
#[derive(Clone)]
struct Cenario {
    titulo: &'static str,
    explicacao: &'static str,
    // EFD
    tipo_operacao: i32,
    cst: i32,
    natureza: i32,
    cfop: i32,
    pa: &'static str,
    emissao_efd: Option<&'static str>,
    valor_item: Option<f64>,
    icms_efd: Option<f64>,
    valor_bc: f64,
    // NFe pareada
    origem: Option<&'static str>,
    emissao_nfe: Option<&'static str>,
    valor_da_nota: Option<f64>,
    icms_nfe: Option<f64>,
    icms_st: Option<f64>,
    ipi: Option<f64>,
    // Situação 04 (executada antes)
    frete: f64,
    glosa_anterior: Option<&'static str>,
    /// Base de cálculo esperada após a Situação 05.
    base_esperada: f64,
}

impl Cenario {
    /// Compra de 1.000,00 com ICMS de 18%, ainda dentro da base (glosa para 820,00).
    fn padrao() -> Self {
        Self {
            titulo: "",
            explicacao: "",
            tipo_operacao: 1,
            cst: 50,
            natureza: 1,
            cfop: 1102,
            pa: "2024-01-01",
            emissao_efd: Some("2024-01-10"),
            valor_item: Some(1000.0),
            icms_efd: Some(180.0),
            valor_bc: 1000.0,
            origem: Some("NFe"),
            emissao_nfe: None,
            valor_da_nota: Some(1000.0),
            icms_nfe: Some(180.0),
            icms_st: Some(0.0),
            ipi: Some(0.0),
            frete: 0.0,
            glosa_anterior: None,
            base_esperada: 820.0,
        }
    }

    /// Compra de 1.000,00 + IPI de 100,00, com ICMS e IPI dentro da base.
    fn com_ipi() -> Self {
        Self {
            valor_bc: 1100.0,
            valor_da_nota: Some(1100.0),
            ipi: Some(100.0),
            ..Self::padrao()
        }
    }
}

/// Monta um DataFrame com uma linha por cenário.
fn dataframe(cenarios: &[Cenario]) -> JoinResult<DataFrame> {
    fn coluna_de<'a, T>(nome: &str, cenarios: &'a [Cenario], f: fn(&'a Cenario) -> T) -> Column
    where
        Series: NamedFrom<Vec<T>, [T]>,
    {
        let valores: Vec<T> = cenarios.iter().map(f).collect();
        Series::new(nome.into(), valores).into()
    }

    let pa = coluna(Left, "pa");
    let emissao_efd = coluna(Left, "data_emissao");
    let emissao_nfe = coluna(Right, "dia_emissao");

    let colunas: Vec<Column> = vec![
        coluna_de(coluna(Left, "tipo_operacao"), cenarios, |c| c.tipo_operacao),
        coluna_de(coluna(Left, "cst"), cenarios, |c| c.cst),
        coluna_de(coluna(Left, "natureza"), cenarios, |c| c.natureza),
        coluna_de(coluna(Left, "cfop"), cenarios, |c| c.cfop),
        coluna_de(pa, cenarios, |c| c.pa),
        coluna_de(emissao_efd, cenarios, |c| c.emissao_efd),
        coluna_de(coluna(Left, "valor_item"), cenarios, |c| c.valor_item),
        coluna_de(coluna(Left, "valor_icms"), cenarios, |c| c.icms_efd),
        coluna_de(coluna(Left, "valor_bc"), cenarios, |c| c.valor_bc),
        coluna_de(coluna(Right, "origem"), cenarios, |c| c.origem),
        coluna_de(emissao_nfe, cenarios, |c| c.emissao_nfe),
        coluna_de(coluna(Right, "valor_item"), cenarios, |c| c.valor_da_nota),
        coluna_de(coluna(Right, "valor_icms"), cenarios, |c| c.icms_nfe),
        coluna_de(coluna(Right, "valor_icms_sub"), cenarios, |c| c.icms_st),
        coluna_de(coluna(Right, "valor_ipi"), cenarios, |c| c.ipi),
        coluna_de(VALOR_DOS_DOCUMENTOS_VINCULADOS, cenarios, |c| c.frete),
        coluna_de(coluna(Middle, "glosar"), cenarios, |c| c.glosa_anterior),
    ];

    let datas: Vec<Expr> = [pa, emissao_efd, emissao_nfe]
        .iter()
        .map(|nome| col(*nome).str().to_date(StrptimeOptions::default()))
        .collect();

    Ok(DataFrame::new(cenarios.len(), colunas)?
        .lazy()
        .with_columns(datas)
        .collect()?)
}

/// Calcula, para cada linha, os passos intermediários usados pela função de glosa.
fn passos(df: &DataFrame) -> JoinResult<DataFrame> {
    let e = expressoes_da_situacao05()?;
    Ok(df
        .clone()
        .lazy()
        .select([
            e.fato_gerador.cast(DataType::String).alias("fato_gerador"),
            e.icms_deduzido.alias("icms"),
            e.icms_st_deduzido.alias("icms_st"),
            e.ipi_deduzido.alias("ipi"),
            e.frete_deduzido.alias("frete"),
            e.teto_pela_efd.alias("teto_pela_efd"),
            e.teto_pela_nfe.alias("teto_pela_nfe"),
            e.no_alcance.alias("no_alcance"),
            e.pareamento_coerente.alias("pareamento_coerente"),
            e.teto.alias("teto"),
            e.situacao.alias("situacao"),
        ])
        .collect()?)
}

fn numero(df: &DataFrame, nome: &str, linha: usize) -> JoinResult<Option<f64>> {
    Ok(df.column(nome)?.cast(&DataType::Float64)?.f64()?.get(linha))
}

fn texto<'a>(df: &'a DataFrame, nome: &str, linha: usize) -> JoinResult<Option<&'a str>> {
    Ok(df.column(nome)?.str()?.get(linha))
}

fn logico(df: &DataFrame, nome: &str, linha: usize) -> JoinResult<bool> {
    Ok(df.column(nome)?.bool()?.get(linha).unwrap_or(false))
}

/// Valor monetário alinhado à direita; "-" quando ausente.
fn rs(valor: Option<f64>) -> String {
    valor.map_or_else(|| format!("{:>16}", "-"), |v| format!("{v:>16.2}"))
}

fn sim_nao(valor: bool) -> &'static str {
    if valor { "sim" } else { "não" }
}

/// Imprime o raciocínio da glosa de um cenário.
fn explicar(
    numero_do_caso: usize,
    c: &Cenario,
    passos: &DataFrame,
    linha: usize,
    base_final: f64,
    mensagem: Option<&str>,
) -> JoinResult<()> {
    let valor = |nome: &str| numero(passos, nome, linha);
    let fato_gerador = texto(passos, "fato_gerador", linha)?.unwrap_or("-");
    let no_alcance = logico(passos, "no_alcance", linha)?;
    let teto = valor("teto")?;
    let situacao = logico(passos, "situacao", linha)?;

    println!("{}", "=".repeat(78));
    println!("Caso {numero_do_caso}: {}", c.titulo);
    println!("  {}", c.explicacao);
    println!();
    println!("  [1] EFD declarada");
    println!(
        "      CST {} | natureza {:02} | CFOP {} | tipo de operação {}",
        c.cst, c.natureza, c.cfop, c.tipo_operacao
    );
    println!("      Valor Total do Item      : {}", rs(c.valor_item));
    println!("      ICMS                     : {}", rs(c.icms_efd));
    println!("      Base de Cálculo          : {}", rs(Some(c.valor_bc)));
    println!(
        "  [2] NFe pareada (origem: {})",
        c.origem.unwrap_or("sem documento")
    );
    println!("      Valor da Nota Proporcional: {}", rs(c.valor_da_nota));
    println!("      ICMS                     : {}", rs(c.icms_nfe));
    println!("      ICMS-ST                  : {}", rs(c.icms_st));
    println!("      IPI                      : {}", rs(c.ipi));
    println!("      Frete (CTe vinculado)    : {}", rs(Some(c.frete)));
    println!("  [3] Marco temporal");
    println!(
        "      Emissão NFe: {} | Emissão EFD: {} | PA: {}",
        c.emissao_nfe.unwrap_or("-"),
        c.emissao_efd.unwrap_or("-"),
        c.pa
    );
    println!("      Fato gerador             : {fato_gerador:>16}");
    println!(
        "      Alcança ICMS (>= {MARCO_DO_ICMS}): {} | IPI (>= {MARCO_DO_IPI}): {}",
        sim_nao(fato_gerador >= MARCO_DO_ICMS),
        sim_nao(fato_gerador >= MARCO_DO_IPI)
    );
    println!("  [4] Deduções");
    println!("      ICMS                     : {}", rs(valor("icms")?));
    println!("      ICMS-ST                  : {}", rs(valor("icms_st")?));
    println!("      IPI                      : {}", rs(valor("ipi")?));
    println!("      Frete (Situação 04)      : {}", rs(valor("frete")?));
    println!("  [5] Tetos da base ('-' = indisponível)");
    println!(
        "      Pela EFD                 : {}",
        rs(valor("teto_pela_efd")?)
    );
    println!(
        "      Pela NFe                 : {}",
        rs(valor("teto_pela_nfe")?)
    );
    println!("      Teto aplicado (o menor)  : {}", rs(teto));
    println!("  [6] Condições");
    println!(
        "      Linha no alcance (crédito, CST 50-56, natureza 01/02, NFe, mercado interno): {}",
        sim_nao(no_alcance)
    );
    println!(
        "      Pareamento coerente (base <= nota + 0,02): {}",
        sim_nao(logico(passos, "pareamento_coerente", linha)?)
    );
    println!("  [7] Resultado");
    if situacao {
        println!(
            "      GLOSA de {:.2}: base {:.2} -> {base_final:.2}",
            c.valor_bc - base_final,
            c.valor_bc
        );
    } else {
        let motivo = if !no_alcance {
            "linha fora do alcance da Situação 05"
        } else {
            match teto {
                None => "não há teto confiável",
                Some(t) if t <= 0.0 => "teto nulo ou negativo",
                Some(_) => "a base já respeita o teto, com tolerância de 0,02",
            }
        };
        println!("      SEM GLOSA ({motivo}): base {base_final:.2}");
    }
    if let Some(m) = mensagem {
        println!("      Mensagem: {m}");
    }
    println!();
    Ok(())
}

/// Executa a função de glosa, imprime o raciocínio de cada caso e confere o resultado.
fn conferir(cenarios: &[Cenario]) -> JoinResult<()> {
    let df = dataframe(cenarios)?;
    let passos = passos(&df)?;
    let resultado = analisar_situacao05(df.lazy())?.collect()?;
    let coluna_bc = coluna(Left, "valor_bc");
    let coluna_glosar = coluna(Middle, "glosar");

    let mut falhas: Vec<String> = Vec::new();
    for (linha, c) in cenarios.iter().enumerate() {
        let base = numero(&resultado, coluna_bc, linha)?.unwrap_or(f64::NAN);
        let mensagem = texto(&resultado, coluna_glosar, linha)?;
        explicar(linha + 1, c, &passos, linha, base, mensagem)?;

        let glosada = logico(&passos, "situacao", linha)?;
        let tem_mensagem = mensagem.is_some_and(|m| m.contains("Situação 05:"));
        let preservou_anterior = c
            .glosa_anterior
            .is_none_or(|anterior| mensagem.is_some_and(|m| m.starts_with(anterior)));

        let base_correta = (base - c.base_esperada).abs() < 0.005;
        if !base_correta || tem_mensagem != glosada || !preservou_anterior {
            falhas.push(format!(
                "caso {} ({}): base {base:.2}, esperada {:.2}",
                linha + 1,
                c.titulo,
                c.base_esperada
            ));
        }
    }

    assert!(falhas.is_empty(), "{falhas:#?}");
    Ok(())
}

#[test]
fn situacao05_valores_tipicos() -> JoinResult<()> {
    conferir(&[
        Cenario {
            titulo: "ICMS de 18% ainda dentro da base",
            explicacao: "x = 1000, z = 180, base declarada = x.",
            ..Cenario::padrao()
        },
        Cenario {
            titulo: "Contribuinte já excluiu o ICMS",
            explicacao: "x = y + z: nada a glosar.",
            valor_bc: 820.0,
            ..Cenario::padrao()
        },
        Cenario {
            titulo: "ICMS já excluído, IPI ainda na base",
            explicacao: "Base 920 = 1100 - 180: resta excluir o IPI de 100.",
            valor_bc: 920.0,
            ..Cenario::com_ipi()
        },
        Cenario {
            titulo: "EFD sem ICMS; NFe com ICMS de 12%",
            explicacao: "Sem ICMS na EFD, vale o destacado na NFe.",
            valor_item: Some(500.0),
            icms_efd: Some(0.0),
            valor_bc: 500.0,
            valor_da_nota: Some(500.0),
            icms_nfe: Some(60.0),
            base_esperada: 440.0,
            ..Cenario::padrao()
        },
        Cenario {
            titulo: "Compra com ICMS-ST",
            explicacao: "Nota 1150 = item 1000 + ICMS-ST 150; o ST sai uma única vez.",
            valor_bc: 1150.0,
            valor_da_nota: Some(1150.0),
            icms_st: Some(150.0),
            ..Cenario::padrao()
        },
    ])
}

#[test]
fn situacao05_marcos_temporais() -> JoinResult<()> {
    let caso = |titulo, data, base_esperada| Cenario {
        titulo,
        explicacao: "Item 1000 + IPI 100; ICMS 180; base declarada 1100.",
        pa: "2023-06-01",
        emissao_efd: Some(data),
        base_esperada,
        ..Cenario::com_ipi()
    };

    conferir(&[
        caso("Véspera do marco do IPI", "2022-12-19", 1100.0),
        caso("Primeiro dia do marco do IPI", "2022-12-20", 1000.0),
        caso("Véspera do marco do ICMS", "2023-04-30", 1000.0),
        caso("Primeiro dia do marco do ICMS", "2023-05-01", 820.0),
        Cenario {
            titulo: "A data da NFe prevalece sobre a da EFD",
            explicacao: "NFe de abril escriturada em maio: o ICMS permanece.",
            emissao_efd: Some("2023-05-03"),
            emissao_nfe: Some("2023-04-28"),
            pa: "2023-05-01",
            base_esperada: 1000.0,
            ..Cenario::com_ipi()
        },
        Cenario {
            titulo: "Sem datas de emissão: vale o Período de Apuração",
            explicacao: "PA de maio/2023 alcança o ICMS.",
            emissao_efd: None,
            pa: "2023-05-01",
            ..Cenario::com_ipi()
        },
    ])
}

#[test]
fn situacao05_limites_de_tolerancia() -> JoinResult<()> {
    let sem_icms_na_efd = Cenario {
        valor_item: Some(46.58),
        icms_efd: None,
        valor_da_nota: Some(46.58),
        icms_nfe: Some(5.59),
        ..Cenario::padrao()
    };

    conferir(&[
        Cenario {
            titulo: "Base 0,02 acima do teto",
            explicacao: "Dentro da tolerância: sem glosa.",
            valor_bc: 820.02,
            base_esperada: 820.02,
            ..Cenario::padrao()
        },
        Cenario {
            titulo: "Base 0,03 acima do teto",
            explicacao: "Fora da tolerância: glosa.",
            valor_bc: 820.03,
            ..Cenario::padrao()
        },
        Cenario {
            titulo: "Base 0,02 acima da nota (limite em ponto flutuante)",
            explicacao: "46,60 - 46,58 = 0,0200000...: o arredondamento mantém o pareamento.",
            valor_bc: 46.60,
            base_esperada: 40.99,
            ..sem_icms_na_efd.clone()
        },
        Cenario {
            titulo: "Base 0,03 acima da nota",
            explicacao: "Pareamento incoerente e EFD sem ICMS: não há teto.",
            valor_bc: 46.61,
            base_esperada: 46.61,
            ..sem_icms_na_efd
        },
    ])
}

#[test]
fn situacao05_nunca_subtrai_duas_vezes() -> JoinResult<()> {
    let frete = Cenario {
        valor_item: Some(100.0),
        icms_efd: Some(18.0),
        valor_da_nota: Some(120.0),
        icms_nfe: Some(18.0),
        frete: 20.0,
        glosa_anterior: Some(GLOSA_DO_FRETE),
        base_esperada: 82.0,
        ..Cenario::padrao()
    };
    let ipi_fora_do_item = Cenario {
        valor_item: Some(100.0),
        icms_efd: Some(18.0),
        valor_da_nota: Some(110.0),
        icms_nfe: Some(18.0),
        ipi: Some(10.0),
        base_esperada: 82.0,
        ..Cenario::padrao()
    };
    let pareamento_parcial = Cenario {
        valor_da_nota: Some(400.0),
        icms_nfe: Some(72.0),
        ..Cenario::padrao()
    };

    conferir(&[
        Cenario {
            titulo: "Pareamento parcial, ICMS já excluído",
            explicacao: "A nota (400) não representa o item: vale só o teto da EFD.",
            valor_bc: 820.0,
            ..pareamento_parcial.clone()
        },
        Cenario {
            titulo: "Pareamento parcial, ICMS ainda na base",
            explicacao: "O teto da EFD basta para a glosa.",
            ..pareamento_parcial
        },
        Cenario {
            titulo: "Frete já glosado pela Situação 04",
            explicacao: "O Valor do Item não contém o frete: só o ICMS sai agora.",
            valor_bc: 100.0,
            ..frete.clone()
        },
        Cenario {
            titulo: "Frete glosado e ICMS já excluído",
            explicacao: "Base 82 após a Situação 04: nada a fazer.",
            valor_bc: 82.0,
            ..frete
        },
        Cenario {
            titulo: "Valor do Item sem IPI, base já correta",
            explicacao: "O IPI (fora do item) não pode ser subtraído outra vez.",
            valor_bc: 82.0,
            ..ipi_fora_do_item.clone()
        },
        Cenario {
            titulo: "Valor do Item com IPI, tudo na base",
            explicacao: "O teto da NFe retira também o IPI.",
            valor_item: Some(110.0),
            valor_bc: 110.0,
            ..ipi_fora_do_item
        },
        Cenario {
            titulo: "EFD sem ICMS e base já líquida",
            explicacao: "440 = 500 - 60 (ICMS da NFe).",
            valor_item: Some(500.0),
            icms_efd: None,
            valor_bc: 440.0,
            valor_da_nota: Some(500.0),
            icms_nfe: Some(60.0),
            base_esperada: 440.0,
            ..Cenario::padrao()
        },
    ])
}

#[test]
fn situacao05_linhas_fora_do_alcance() -> JoinResult<()> {
    let fora = |titulo| Cenario {
        titulo,
        explicacao: "Mesma compra do caso padrão, com a característica do título alterada.",
        base_esperada: 1000.0,
        ..Cenario::padrao()
    };

    conferir(&[
        Cenario {
            cst: 49,
            ..fora("CST 49 não dá crédito")
        },
        Cenario {
            cst: 60,
            ..fora("CST 60: crédito presumido")
        },
        Cenario {
            natureza: 3,
            ..fora("Natureza 03: serviço utilizado como insumo")
        },
        Cenario {
            cfop: 3102,
            ..fora("CFOP 3102: importação")
        },
        Cenario {
            tipo_operacao: 2,
            cst: 1,
            ..fora("Operação de saída (CST 01)")
        },
        Cenario {
            origem: Some("CTe"),
            ..fora("Documento pareado é um CTe")
        },
        Cenario {
            origem: None,
            ..fora("Sem documento pareado")
        },
        Cenario {
            icms_efd: None,
            valor_da_nota: None,
            ..fora("Sem ICMS na EFD e sem valor da nota")
        },
    ])
}

#[test]
fn situacao05_valores_extremos() -> JoinResult<()> {
    let sem_tributos = Cenario {
        icms_efd: None,
        icms_nfe: None,
        icms_st: None,
        ipi: None,
        ..Cenario::padrao()
    };

    conferir(&[
        Cenario {
            titulo: "Base zero",
            explicacao: "Linha já glosada integralmente.",
            valor_bc: 0.0,
            base_esperada: 0.0,
            ..Cenario::padrao()
        },
        Cenario {
            titulo: "Base muito abaixo do teto",
            explicacao: "A glosa nunca aumenta a base.",
            valor_bc: 10.0,
            base_esperada: 10.0,
            ..Cenario::padrao()
        },
        Cenario {
            titulo: "Todos os tributos ausentes (nulos)",
            explicacao: "Nulo vale zero.",
            base_esperada: 1000.0,
            ..sem_tributos.clone()
        },
        Cenario {
            titulo: "Valor do Item ausente",
            explicacao: "O teto da EFD fica indisponível; vale o da NFe.",
            valor_item: None,
            ..Cenario::padrao()
        },
        Cenario {
            titulo: "Valor da Nota ausente",
            explicacao: "O teto da NFe fica indisponível; vale o da EFD.",
            valor_da_nota: None,
            ..Cenario::padrao()
        },
        Cenario {
            titulo: "Teto igual a zero",
            explicacao: "ICMS igual ao item: dado suspeito, não zera a base.",
            icms_efd: Some(1000.0),
            base_esperada: 1000.0,
            ..Cenario::padrao()
        },
        Cenario {
            titulo: "Teto negativo",
            explicacao: "ICMS-ST maior que a nota: não gera base negativa.",
            icms_st: Some(1200.0),
            base_esperada: 1000.0,
            ..sem_tributos.clone()
        },
        Cenario {
            titulo: "Valores de centavos",
            explicacao: "Diferença de 0,01 fica na tolerância.",
            valor_item: Some(0.05),
            icms_efd: Some(0.01),
            valor_bc: 0.05,
            valor_da_nota: Some(0.05),
            icms_nfe: Some(0.01),
            base_esperada: 0.05,
            ..Cenario::padrao()
        },
        Cenario {
            titulo: "Valores na casa do bilhão",
            explicacao: "Sem perda relevante de precisão.",
            valor_item: Some(1_000_000_000.0),
            icms_efd: Some(180_000_000.0),
            valor_bc: 1_000_000_000.0,
            valor_da_nota: Some(1_000_000_000.0),
            icms_nfe: Some(180_000_000.0),
            base_esperada: 820_000_000.0,
            ..Cenario::padrao()
        },
        Cenario {
            titulo: "Bem do insumo (natureza 02), CFOP interestadual e CST 56",
            explicacao: "Limite superior da faixa de CST alcançada.",
            cst: 56,
            natureza: 2,
            cfop: 2101,
            ..Cenario::padrao()
        },
    ])
}
