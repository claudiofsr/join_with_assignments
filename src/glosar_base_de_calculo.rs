use std::{env, fs::File, io::Write};

use crate::{
    Arguments, DataFrameExtension, ExprExtension, JoinResult, LazyFrameExtension,
    PERIODO_DE_APURACAO_FINAL, PERIODO_DE_APURACAO_INICIAL,
    Side::{Left, Middle, Right},
    ToLiteralListExpr, adicionar_coluna_periodo_de_apuracao_inicial_e_final,
    aliquotas_reduzidas_lc_224, codigo_nat_01, coluna, configure_the_environment, cst_50_a_56,
    equal, format_list_dates, operacoes_de_credito,
    regime_fiscal::*,
    unequal,
};
use polars::prelude::*;

/// CFOP de Armazenagem de mercadoria
pub const CFOP_DE_ARMAZENAGEM: [i32; 10] =
    [5905, 5907, 5923, 5934, 5949, 6905, 6907, 6923, 6934, 6949];

/// CFOP de Industrialização por encomenda
pub const CFOP_DE_INDUSTRIALIZACAO: [i32; 8] = [1124, 1125, 2124, 2125, 5124, 5125, 6124, 6125];

/// Performs tax basis adjustments (Glosas) based on multiple fiscal compliance rules.
///
/// This function chains several analysis steps, each representing a "Situation"
/// where the tax credit might be disallowed or adjusted according to Brazilian legislation.
pub fn glosar_bc(dataframe: &DataFrame, args: &Arguments) -> JoinResult<DataFrame> {
    let lazyframe: LazyFrame = dataframe.clone().lazy();

    // Inject tax-related auxiliary columns
    let lazyframe: LazyFrame = adicionar_coluna_de_aliquota_zero(lazyframe)?;
    let lazyframe: LazyFrame = adicionar_coluna_de_credito_presumido(lazyframe)?;
    let lazyframe: LazyFrame = adicionar_coluna_de_incidencia_monofasica(lazyframe)?;

    let lazyframe: LazyFrame = lazyframe.adicionar_colunas_auxiliares();

    // Sequence of analysis "Situations"
    let lazyframe: LazyFrame = analisar_situacao01(lazyframe)?;
    let lazyframe: LazyFrame = analisar_situacao02(lazyframe, args)?;
    let lazyframe: LazyFrame = analisar_situacao03(lazyframe)?;
    let lazyframe: LazyFrame = analisar_situacao04(lazyframe)?;
    // let lazyframe: LazyFrame = analisar_situacao05(lazyframe)?;
    let lazyframe: LazyFrame = analisar_situacao06a(lazyframe)?;
    let lazyframe: LazyFrame = analisar_situacao06b(lazyframe)?;
    let lazyframe: LazyFrame = analisar_situacao07(lazyframe)?;
    let lazyframe: LazyFrame = analisar_situacao08(lazyframe)?;
    let lazyframe: LazyFrame = analisar_situacao09(lazyframe)?;
    let lazyframe: LazyFrame = analisar_situacao10(lazyframe)?;
    let lazyframe: LazyFrame = analisar_situacao11(lazyframe)?;
    let lazyframe: LazyFrame = analisar_situacao12(lazyframe)?;
    // let lazyframe: LazyFrame = analisar_situacao13(lazyframe)?;
    // let lazyframe: LazyFrame = analisar_situacao14(lazyframe)?;

    let lazyframe: LazyFrame = analisar_situacao15(lazyframe)?;
    let lazyframe: LazyFrame = analisar_situacao16(lazyframe)?;

    Ok(lazyframe.format_values().collect()?.sort_by_columns(None)?)
}

/// Checks if the tax regime (CRT) belongs to 'Simples Nacional' or MEI (1 or 4).
///
/// Código de Regime Tributário (CRT) igual a 1 ou 4 com direito a crédito
///
/// Returns a boolean Expression.
fn optante_do_simples_nacional_ou_mei() -> JoinResult<Expr> {
    let regime_tributario: &str = coluna(Right, "regime_tributario"); // "CRT : NF (Todos)"

    let series = Series::from_iter([1, 4]);
    let literal_series: Expr = series.to_list_expr()?;

    // Verifica se o valor está na lista [1, 4]
    Ok(col(regime_tributario).is_in(literal_series, true))
}

/// CFOPs relacionados a Serviços de Armazenagem ou Industrialização por encomenda.
///
/// Estes serviços são insumos com direito a crédito das Contribuições
/// e devem ser excluídos das glosas.
fn expr_cfop_de_insumos(cfop: &str) -> PolarsResult<Expr> {
    let valores: Vec<i32> = [
        CFOP_DE_ARMAZENAGEM.as_slice(),
        CFOP_DE_INDUSTRIALIZACAO.as_slice(),
    ]
    .concat();
    let series: Series = valores.iter().collect();
    let lista: Expr = series.to_list_expr()?;

    Ok(col(cfop).is_not_null().and(col(cfop).is_in(lista, true)))
}

/// Expressão: o texto da coluna contém o padrão (regex) fornecido.
fn contem(coluna: &str, padrao: &str) -> Expr {
    col(coluna).str().contains(lit(padrao.to_string()), false)
}

/// Primeiro Período de Apuração (aaaa-mm) sujeito à redução linear de benefícios da LC nº 224/2025
/// (abril de 2026), expresso como índice de mês (`ano * 12 + mês`).
const INICIO_DA_LC_224: i32 = 2026 * 12 + 4;

/// Prazo prescricional do crédito extemporâneo (Decreto nº 20.910/1932, art. 1º):
/// cinco anos contados do primeiro dia do mês subsequente ao da operação,
/// ou seja, 1 + 60 meses (limite conservador: considera o primeiro dia do Período de Apuração).
const MESES_PARA_PRESCRICAO_DO_CREDITO: i32 = 61;

/// Índice de mês (`ano * 12 + mês`) de uma coluna do tipo data.
fn indice_do_mes(coluna: &str) -> Expr {
    col(coluna).dt().year().cast(DataType::Int32) * lit(12)
        + col(coluna).dt().month().cast(DataType::Int32)
}

/// Coluna auxiliar: NCM com alíquota zero (preenchida por `adicionar_coluna_de_aliquota_zero`).
const ALIQUOTA_ZERO: &str = "Alíquota Zero";

/// Coluna auxiliar: NCM com incidência monofásica (preenchida por `adicionar_coluna_de_incidencia_monofasica`).
const INCIDENCIA_MONOFASICA: &str = "Incidência Monofásica";

/// Filtro comum às Situações 03 e 07: operação de crédito (CST 50 a 56, excluído o crédito
/// presumido) escriturada a partir de NFe de fornecedor tributado pelo regime normal
/// (fora Simples Nacional/MEI), com CFOP que não seja de insumos e documento conferido.
fn filtro_de_aquisicoes_com_nfe() -> JoinResult<Expr> {
    let verificacao: &str = coluna(Middle, "verificacao"); // "Verificação dos Valores: EFD x Docs Fiscais";
    let cfop: &str = coluna(Right, "cfop");
    let origem_do_item: &str = coluna(Right, "origem"); // "Registro de Origem do Item : NF Item (Todos)"
    let regime_tributario: &str = coluna(Right, "regime_tributario"); // "CRT : NF (Todos)"

    let nfe: Expr = col(origem_do_item).str().contains(lit(r"(?i)NFe"), false);

    Ok(operacoes_de_credito()?
        .and(cst_50_a_56()?)
        .and(
            col(regime_tributario)
                .is_null()
                .or(optante_do_simples_nacional_ou_mei()?.not()),
        )
        .and(col(origem_do_item).is_null().or(nfe))
        .and(col(cfop).is_null().or(expr_cfop_de_insumos(cfop)?.not()))
        .and(col(verificacao).is_not_null()))
}

/// Aquisição para revenda (natureza 01) de bem de incidência monofásica.
///
/// Situação 07 (tributação concentrada, art. 60 da IN RFB nº 2.121/2022); exclui os bens sujeitos à
/// substituição tributária (Situação 16). A Situação 03 exclui estas linhas para não haver sobreposição.
fn revenda_de_monofasico() -> JoinResult<Expr> {
    Ok(codigo_nat_01()?
        .and(col(INCIDENCIA_MONOFASICA).is_not_null())
        .and(
            ncm_sujeito_a_substituicao_tributaria()
                .fill_null(lit(false))
                .not(),
        )
        .fill_null(lit(false)))
}

/// Aquisição para revenda (natureza 01) de bem sujeito à substituição tributária
/// (motocicletas e cigarros; arts. 15 e 16 da IN RFB nº 2.121/2022).
///
/// Situação 16; a Situação 03 exclui estas linhas para não haver sobreposição.
fn revenda_de_substituicao_tributaria() -> JoinResult<Expr> {
    Ok(codigo_nat_01()?
        .and(ncm_sujeito_a_substituicao_tributaria())
        .fill_null(lit(false)))
}

/// **Situation 01:** Disallows credits from canceled NF-e/CT-e documents.
///
/// NFe/CTe cancelado: a operação não se aperfeiçoou, logo inexiste aquisição que sustente o crédito
/// (art. 3º, caput e § 1º, I, e § 3º, I, das Leis nº 10.637/2002 e nº 10.833/2003). O cancelamento é disciplinado
/// pelos Ajustes SINIEF 07/05 (NF-e) e 09/07 (CT-e); a escrituração só prova a favor do
/// contribuinte quando lastreada em documentos hábeis (art. 9º, § 1º, do Decreto-Lei nº 1.598/1977).
fn analisar_situacao01(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let cancelada: &str = coluna(Right, "cancelada");

    let pattern: Expr = lit(r"(?i)^\s*Sim"); // regex
    let docs_cancelados: Expr = col(cancelada).str().contains(pattern, false);

    let situacao_01: Expr = operacoes_de_credito()?
        .and(col(cancelada).is_not_null())
        .and(docs_cancelados);

    println!("situacao_01: {situacao_01:?}\n");

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 01:"),
            lit("Documento Fiscal (NFe/CTe) Cancelado: a operação não se aperfeiçoou"),
            lit("e não há aquisição de bem ou serviço que sustente o crédito"),
            lit("(art. 3º, caput e § 1º, I, e § 3º, I, das Leis nº 10.637/2002 e nº 10.833/2003;"),
            lit("arts. 173 e 175 da IN RFB nº 2.121/2022; Ajustes SINIEF 07/05 e 09/07;"),
            lit("art. 9º, § 1º, do Decreto-Lei nº 1.598/1977)."),
            lit("&"),
        ],
        " ",
        true,
    );

    let lf_result: LazyFrame = aplicar_situacao(lazyframe, situacao_01, mensagem, lit(0))?;

    Ok(lf_result)
}

/// **Situation 02:** Disallows extemporaneous credits (issued outside the calculation period).
///
/// Concentra todo o crédito extemporâneo: o documento emitido fora da janela do Período de
/// Apuração (art. 3º, § 1º, I e II, das Leis nº 10.637/2002 e nº 10.833/2003: crédito sobre as
/// aquisições "no mês") e, quando também decorridos mais de cinco anos, a prescrição
/// (art. 1º do Decreto nº 20.910/1932; Soluções de Consulta Cosit nº 54/2021 e nº 114/2024).
fn analisar_situacao02(lazyframe: LazyFrame, args: &Arguments) -> JoinResult<LazyFrame> {
    // Adicionar 2 colunas temporárias: "Período de Apuração Inicial" e "Período de Apuração Final".
    let lazyframe: LazyFrame =
        adicionar_coluna_periodo_de_apuracao_inicial_e_final(lazyframe, args)?;

    let lf_result: LazyFrame = glosar_extemporaneo(lazyframe)?;

    // Remover 2 colunas temporárias
    let lf_result: LazyFrame =
        lf_result.drop_columns(&[PERIODO_DE_APURACAO_INICIAL, PERIODO_DE_APURACAO_FINAL])?;

    Ok(lf_result)
}

/// Glosa o crédito extemporâneo (colunas temporárias de Período de Apuração já adicionadas).
fn glosar_extemporaneo(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let periodo_de_apuracao: &str = coluna(Left, "pa"); // "Período de Apuração"
    let dia_emissao: &str = coluna(Right, "dia_emissao"); // "Dia da Emissão : NF Item (Todos)",

    let fora_da_janela: Expr = col(dia_emissao)
        .lt(col(PERIODO_DE_APURACAO_INICIAL))
        .or(col(dia_emissao).gt(col(PERIODO_DE_APURACAO_FINAL)));

    let prescrito: Expr = col(periodo_de_apuracao).is_not_null().and(
        (indice_do_mes(periodo_de_apuracao) - indice_do_mes(dia_emissao))
            .gt(lit(MESES_PARA_PRESCRICAO_DO_CREDITO)),
    );

    let situacao_02: Expr = operacoes_de_credito()?
        .and(col(dia_emissao).is_not_null())
        .and(fora_da_janela.or(prescrito.clone()));

    println!("situacao_02: {situacao_02:?}\n");

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 02:"),
            lit("Crédito extemporâneo."),
            lit("O documento fiscal foi emitido fora do Período de Apuração em que o crédito foi apropriado,"),
            lit("sem retificação da EFD-Contribuições do período da operação;"),
            lit("o crédito é calculado sobre as aquisições efetuadas “no mês”"),
            lit("(art. 3º, § 1º, I e II, das Leis nº 10.637/2002 e nº 10.833/2003)."),
            when(prescrito)
                .then(lit(
                    "Direito prescrito: decorridos mais de 5 anos contados do primeiro dia do mês subsequente ao da operação (art. 163 da IN RFB nº 2.121/2022; art. 1º do Decreto nº 20.910/1932).",
                ))
                .otherwise(lit(NULL)),
            lit("&"),
        ],
        " ",
        true,
    );

    aplicar_situacao(lazyframe, situacao_02, mensagem, lit(0))
}

/// **Situation 03:** Disallows credits for items with zero tax rate (not subject to payment).
///
/// Art. 3º, § 2º, II, das Leis nº 10.637/2002 e nº 10.833/2003 e, desde o Período de Apuração de
/// abril/2026, art. 4º, § 7º, da LC nº 224/2025. A revenda de bens monofásicos é a Situação 07.
fn analisar_situacao03(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let periodo_de_apuracao: &str = coluna(Left, "pa"); // "Período de Apuração"

    let aliq_pis: &str = coluna(Right, "aliq_pis");
    let aliq_cof: &str = coluna(Right, "aliq_cof");

    // Alíquotas de PIS/PASEP e de COFINS com valores não positivos
    let aliquotas_pis_sem_valor: Expr = col(aliq_pis).is_null().or(col(aliq_pis).eq(lit(0)));
    let aliquotas_cof_sem_valor: Expr = col(aliq_cof).is_null().or(col(aliq_cof).eq(lit(0)));
    let aliquotas_sem_valor: Expr = aliquotas_pis_sem_valor.and(aliquotas_cof_sem_valor);

    // Desde o Período de Apuração de abril/2026 a alíquota zero passou a 10% da alíquota padrão
    // (LC nº 224/2025), sem direito a crédito para o adquirente (art. 4º, § 7º).
    let reducao_lc_224: Expr = col(periodo_de_apuracao)
        .is_not_null()
        .and(indice_do_mes(periodo_de_apuracao).gt_eq(lit(INICIO_DA_LC_224)))
        .and(aliquotas_reduzidas_lc_224(aliq_pis, aliq_cof));

    let aliquotas_sem_pagamento: Expr = aliquotas_sem_valor.or(reducao_lc_224.clone());

    // A revenda de bens monofásicos (Situação 07) e de bens sujeitos à substituição tributária
    // (Situação 16) é tratada exclusivamente nessas situações.
    let situacao_03: Expr = filtro_de_aquisicoes_com_nfe()?
        .and(col(ALIQUOTA_ZERO).is_not_null())
        .and(aliquotas_sem_pagamento)
        .and(
            revenda_de_monofasico()?
                .or(revenda_de_substituicao_tributaria()?)
                .not(),
        );

    println!("situacao_03: {situacao_03:?}\n");

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 03:"),
            lit("Aquisição de bens ou serviços não sujeitos ao pagamento da contribuição."),
            lit("De acordo com o inciso II do § 2º do art. 3º das Leis 10.637/2002 e 10.833/2003 e o art. 160, I, da IN RFB nº 2.121/2022,"),
            lit("não dará direito a crédito o valor da aquisição de bens ou serviços"),
            lit("não sujeitos ao pagamento da contribuição."),
            lit("Conforme NFe/CTe de aquisição,"),
            when(reducao_lc_224)
                .then(lit(
                    "foram constatadas alíquotas de PIS/PASEP e de COFINS reduzidas a 10% das alíquotas padrão, sem direito a crédito (art. 4º, § 7º, da LC 224/2025).",
                ))
                .otherwise(lit(
                    "foram constatadas alíquotas de PIS/PASEP e de COFINS iguais a Zero.",
                )),
            col(ALIQUOTA_ZERO),
            lit("&"),
        ],
        " ",
        true,
    );

    aplicar_situacao(lazyframe, situacao_03, mensagem, lit(0))
}

/// **Situation 04:** Checks if freight was improperly added to the input basis when paid by the sender.
fn analisar_situacao04(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let valor_total_do_item: &str = coluna(Left, "valor_item"); // "Valor Total do Item"
    let valor_bc: &str = coluna(Left, "valor_bc"); // "Valor da Base de Cálculo das Contribuições"
    let valor_da_nota_proporcional_nfe: &str = coluna(Right, "valor_item"); // "Valor da Nota Proporcional : NF Item (Todos) SOMA"

    let tomador1: &str = coluna(Right, "tomador_papel1");
    let tomador2: &str = coluna(Right, "tomador_papel2");

    let cnpj_base_do_contribuinte = "CNPJ Base do Contribuinte";
    let cnpj_base_do_remetente = "CNPJ Base do Remetente";
    let cnpj_base_do_destinatario = "CNPJ Base do Destinatário";
    let valor_cte_vinculado = "Valor Total de Documentos Vinculados";

    // "CNPJ Base do Contribuinte" eq "CNPJ Base do Destinatário"
    // O Contribuinte é o Destinatário das operações.
    let destinatario_das_operacoes: Expr =
        equal(cnpj_base_do_contribuinte, cnpj_base_do_destinatario);

    // "CNPJ Base do Remetente"  eq "CNPJ Base do Destinatário": operação de transferência
    // "CNPJ Base do Remetente" neq "CNPJ Base do Destinatário": operação de compra
    let cnpjs_distintos: Expr = unequal(cnpj_base_do_remetente, cnpj_base_do_contribuinte);

    let operacao_de_compra: Expr = destinatario_das_operacoes.and(cnpjs_distintos);

    let valores_iguais: Expr = equal(valor_bc, valor_da_nota_proporcional_nfe);

    // O Tomador do CTe é o Remetente
    let pattern: Expr = lit(r"(?i)Remetente"); // regex
    let tomador_remetente1: Expr = col(tomador1).str().contains(pattern.clone(), false);
    let tomador_remetente2: Expr = col(tomador2).str().contains(pattern, false);
    let tomador_remetente: Expr = tomador_remetente1.or(tomador_remetente2);

    let cte_valor_minimo = col(valor_cte_vinculado).gt(lit(10));
    let delta: Expr = col(valor_bc) - col(valor_total_do_item) - col(valor_cte_vinculado);
    let base_calculo_superestimada = delta.gt_eq(lit(-0.02));
    let valor_justo: Expr = col(valor_bc) - col(valor_cte_vinculado);

    let situacao_04: Expr = operacoes_de_credito()?
        .and(optante_do_simples_nacional_ou_mei()?.not())
        .and(valores_iguais)
        .and(operacao_de_compra)
        .and(tomador_remetente)
        .and(cte_valor_minimo)
        .and(base_calculo_superestimada);

    println!("situacao_04: {situacao_04:?}\n");

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 04:"),
            lit("Acréscimo Indevido do Frete na Base de Cálculo do Crédito"),
            lit(
                "(a base do crédito é o valor de aquisição do bem, art. 3º, § 1º, I, das Leis nº 10.637/2002 e nº 10.833/2003, no qual frete e seguro só se integram quando suportados pelo comprador — Parecer Normativo Cosit nº 5/2018, item 158, e art. 173, § 2º, da IN RFB nº 2.121/2022;",
            ),
            lit(
                "o frete na operação de venda cujo ônus é suportado pelo vendedor gera crédito somente para o vendedor, art. 3º, IX, da Lei nº 10.833/2003),",
            ),
            lit(
                "tal que o fornecedor do insumo quem efetuou o pagamento do frete, remetente tomador.",
            ),
            lit(
                "Ver colunas: [CTe - Remetente das mercadorias transportadas: CNPJ/CPF de Conhecimento] e",
            ),
            lit("[Descrição CTe - Indicador do 'papel' do tomador do serviço de Conhecimento] e"),
            lit(
                "[CNPJ Base do Remetente] e [CNPJ Base do Destinatário] e [Valor Total de Documentos Vinculados].",
            ),
            lit("Valor da Base de Cálculo = "),
            col(valor_bc).round_expr(2),
            lit("-"),
            col(valor_cte_vinculado).round_expr(2),
            lit("="),
            valor_justo.clone().round_expr(2),
            lit("&"),
        ],
        " ",
        true,
    );

    let lf_result: LazyFrame = aplicar_situacao(lazyframe, situacao_04, mensagem, valor_justo)?;

    Ok(lf_result)
}

#[allow(dead_code)]
fn analisar_situacao05(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let valor_bc: &str = coluna(Left, "valor_bc"); // "Valor da Base de Cálculo das Contribuições"
    let valor_da_nota_proporcional_nfe: &str = coluna(Right, "valor_item"); // "Valor da Nota Proporcional : NF Item (Todos) SOMA";
    // let valor_da_base_calculo_icms_nfe: &str = coluna(Right, "valor_bc_icms"); // "ICMS: Base de Cálculo : NF Item (Todos) SOMA"

    let valores_iguais_nota_prop: Expr = equal(valor_bc, valor_da_nota_proporcional_nfe);
    //let valores_iguais_base_icms: Expr = col(valor_da_bcal_da_efd).eq(col(valor_da_base_calculo_icms_nfe));

    let delta: Expr = col(valor_bc) - col("ICMS: Valor do Tributo : NF Item (Todos) SOMA");
    let boolean = col("ICMS: Valor do Tributo : NF Item (Todos) SOMA").gt(lit(0));

    let situacao_05: Expr = operacoes_de_credito()?
        .and(valores_iguais_nota_prop)
        .and(boolean);

    println!("situacao_05: {situacao_05:?}\n");

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 05:"),
            lit("Excluir valor do ICMS destacado em Nota Fiscal da Base de Cálculo das"),
            lit("Contribuições. O valor da Base de Cálculo foi alterado de"),
            col(valor_bc).round_expr(2),
            lit("para"),
            delta.clone().round_expr(2),
            lit("&"),
        ],
        " ",
        true,
    );

    let lf_result: LazyFrame = aplicar_situacao(lazyframe, situacao_05, mensagem, delta)?;

    Ok(lf_result)
}

// ----------------------------------------------------------------------------
// Situações 06a e 06b: Documento Fiscal escriturado em mais de um Período de Apuração
// ----------------------------------------------------------------------------

/// Tamanho mínimo (em bytes) para que uma chave seja considerada de um Documento Fiscal.
const TAMANHO_MINIMO_DA_CHAVE: u32 = 10;

// Colunas temporárias compartilhadas pelas Situações 06a e 06b.
const CHAVES_UNIFICADAS: &str = "Chaves de Documentos Fiscais";
const SOMA_DOS_ITENS: &str = "Soma dos Valores dos Itens";
const PERIOD_COUNT: &str = "Nº de Períodos";
const PERIODOS: &str = "Períodos de Apuração";
const PERIODO_VALIDO: &str = "Período Válido";
const PERIODOS_INVALIDOS: &str = "Períodos Inválidos";
const PERIODOS_FORMATADOS: &str = "Períodos Formatados";

/// Colunas temporárias trazidas pelo join dos grupos de períodos.
const COLUNAS_TEMPORARIAS_DE_PERIODOS: [&str; 6] = [
    SOMA_DOS_ITENS,
    PERIOD_COUNT,
    PERIODOS,
    PERIODO_VALIDO,
    PERIODOS_INVALIDOS,
    PERIODOS_FORMATADOS,
];

/// Agrupa por `chaves` e identifica os Documentos Fiscais utilizados em
/// mais de um Período de Apuração.
///
/// **Somente operações de crédito participam do agrupamento.** Linhas de saída,
/// devoluções (ex.: CST 49) e demais operações não podem definir o período
/// "válido" de um documento de crédito; do contrário, um crédito legítimo
/// seria glosado por existir uma linha não creditável em período anterior.
fn agrupar_periodos_por_chaves(
    lazyframe: &LazyFrame,
    chaves: &[&str],
    filtro_das_chaves: Expr,
) -> JoinResult<DataFrame> {
    let periodo_de_apuracao: &str = coluna(Left, "pa"); // "Período de Apuração"
    let valor_item: &str = coluna(Left, "valor_item"); // "Valor Total do Item"

    let chaves_expr: Vec<Expr> = chaves.iter().map(|chave| col(*chave)).collect();
    let ordenacao: Vec<Expr> = std::iter::once(col(PERIODO_VALIDO))
        .chain(chaves_expr.iter().cloned())
        .collect();

    let grupos: DataFrame = lazyframe
        .clone()
        .filter(operacoes_de_credito()?)
        .filter(col(periodo_de_apuracao).is_not_null())
        .filter(filtro_das_chaves)
        .group_by(chaves_expr)
        .agg([
            // Períodos de Apuração distintos (ordenados) de cada documento.
            col(periodo_de_apuracao)
                .unique()
                .sort(SortOptions::default())
                .alias(PERIODOS),
            // Quantidade de Períodos de Apuração distintos.
            col(periodo_de_apuracao)
                .unique()
                .count()
                .alias(PERIOD_COUNT),
            col(valor_item).sum().alias(SOMA_DOS_ITENS),
        ])
        .filter(col(PERIOD_COUNT).gt(1)) // documentos repetidos
        // Primeiro (menor) Período de Apuração: o único válido.
        .with_column(col(PERIODOS).list().first().alias(PERIODO_VALIDO))
        // Demais períodos (inválidos).
        .with_column(
            col(PERIODOS)
                .list()
                .slice(lit(1), lit(u32::MAX))
                .alias(PERIODOS_INVALIDOS),
        )
        .with_column(format_list_dates(PERIODOS).alias(PERIODOS_FORMATADOS))
        .sort_by_exprs(
            ordenacao,
            // https://github.com/pola-rs/polars/pull/15590
            SortMultipleOptions::default()
                .with_maintain_order(true)
                .with_multithreaded(true)
                .with_order_descending(false)
                .with_nulls_last(false),
        )
        .collect()?;

    Ok(grupos)
}

/// Condição comum da Situação 06: crédito em Período de Apuração posterior ao
/// primeiro, cuja soma dos itens excede o valor total do documento.
fn condicao_de_multiplos_periodos() -> PolarsResult<Expr> {
    let periodo_de_apuracao: &str = coluna(Left, "pa");
    let valor_total: &str = coluna(Right, "valor_total"); // "Valor Total : NF (Todos) SOMA"

    Ok(operacoes_de_credito()?
        .and(col(PERIOD_COUNT).is_not_null())
        .and(col(periodo_de_apuracao).is_not_null())
        .and(col(PERIOD_COUNT).gt(1)) // Múltipla utilização de Docs Fiscais
        .and(col(periodo_de_apuracao).neq(col(PERIODO_VALIDO)))
        .and(
            col(SOMA_DOS_ITENS)
                .round_expr(2)
                .gt(col(valor_total).round_expr(2))
                .or(col(SOMA_DOS_ITENS).is_null())
                .or(col(valor_total).is_null()),
        ))
}

/// Aplica a glosa da Situação 06 às linhas de crédito de `lazyframe`
/// cujos documentos constam em `grupos`.
///
/// `identificacao` são os trechos da mensagem que identificam o documento.
fn aplicar_glosa_de_periodos_multiplos(
    lazyframe: LazyFrame,
    grupos: &DataFrame,
    chaves: &[&str],
    identificacao: Vec<Expr>,
) -> JoinResult<LazyFrame> {
    if grupos.height() == 0 {
        return Ok(lazyframe);
    }

    let glosar: &str = coluna(Middle, "glosar");
    let chaves_expr: Vec<Expr> = chaves.iter().map(|chave| col(*chave)).collect();

    let lz_unificado: LazyFrame = lazyframe.join(
        grupos.clone().lazy(),
        chaves_expr.clone(),
        chaves_expr,
        JoinType::Left.into(),
    );

    let mut partes: Vec<Expr> = vec![
        col(glosar),
        lit("Situação 06:"),
        lit("Duplicidade de Escrituração de Documento Fiscal."),
        lit("O crédito é calculado sobre a aquisição efetuada no mês e não pode ser descontado"),
        lit("mais de uma vez sobre o mesmo documento (art. 3º, § 1º, I e II, das Leis"),
        lit("nº 10.637/2002 e nº 10.833/2003; arts. 173 e 175 da IN RFB nº 2.121/2022)."),
        lit("Documento Fiscal utilizado em mais de um Período de Apuração (PA) distinto."),
    ];
    partes.extend(identificacao);
    partes.extend([
        lit("pertence a"),
        col(PERIOD_COUNT),
        lit("Períodos de Apuração distintos:"),
        col(PERIODOS_FORMATADOS),
        lit("&"),
    ]);

    let mensagem: Expr = concat_str(partes, " ", true);

    let lf_result: LazyFrame = aplicar_situacao(
        lz_unificado,
        condicao_de_multiplos_periodos()?,
        mensagem,
        lit(0),
    )?;

    Ok(lf_result.drop_columns(&COLUNAS_TEMPORARIAS_DE_PERIODOS)?)
}

/// Exibe e grava em `arquivo` os documentos utilizados em períodos distintos.
fn relatar_periodos_multiplos(mut grupos: DataFrame, arquivo: &str) -> JoinResult<()> {
    let number_of_rows = grupos.height();

    if number_of_rows == 0 {
        return Ok(());
    }

    grupos.drop_in_place(PERIODOS_FORMATADOS)?;

    // Imprimir todas as linhas do DataFrame
    unsafe {
        env::set_var("POLARS_FMT_MAX_ROWS", number_of_rows.to_string());
    }
    println!("Documentos Fiscais utilizados em Períodos de Apuração distintos: {grupos}\n");

    let mut file = File::create(arquivo)?;
    file.write_all(grupos.to_string().as_bytes())?;
    println!("DataFrame salvo em '{arquivo}'\n");

    configure_the_environment(); // Retornar à configuração padrão.

    Ok(())
}

/// Núcleo (sem efeitos colaterais) da Situação 06a.
///
/// Retorna o LazyFrame glosado e o DataFrame com os documentos duplicados.
fn detectar_situacao06a(lazyframe: LazyFrame) -> JoinResult<(LazyFrame, DataFrame)> {
    let chave_efd: &str = coluna(Left, "chave");
    let chave_nfe: &str = coluna(Right, "chave");

    // Unificar as chaves da EFD e da NFe/CTe: prioriza a chave da EFD.
    let lazyframe: LazyFrame = lazyframe.with_column(
        when(col(chave_efd).is_not_null())
            .then(col(chave_efd))
            .otherwise(col(chave_nfe))
            .alias(CHAVES_UNIFICADAS),
    );

    let chaves = [CHAVES_UNIFICADAS];
    let filtro_das_chaves: Expr = col(CHAVES_UNIFICADAS).is_not_null().and(
        col(CHAVES_UNIFICADAS)
            .str()
            .len_bytes()
            .gt(lit(TAMANHO_MINIMO_DA_CHAVE)),
    );

    let grupos: DataFrame = agrupar_periodos_por_chaves(&lazyframe, &chaves, filtro_das_chaves)?;

    let lf_result: LazyFrame = aplicar_glosa_de_periodos_multiplos(
        lazyframe,
        &grupos,
        &chaves,
        vec![lit("A chave"), col(CHAVES_UNIFICADAS)],
    )?;

    Ok((lf_result.drop_columns(&[CHAVES_UNIFICADAS])?, grupos))
}

/// Núcleo (sem efeitos colaterais) da Situação 06b.
///
/// Retorna o LazyFrame glosado e o DataFrame com os documentos duplicados.
fn detectar_situacao06b(lazyframe: LazyFrame) -> JoinResult<(LazyFrame, DataFrame)> {
    let registro: &str = coluna(Left, "registro");
    let cnpj_particip: &str = coluna(Left, "cnpj_particip");
    let num_doc: &str = coluna(Left, "num_doc");

    let chaves = [cnpj_particip, num_doc];
    let filtro_das_chaves: Expr = col(registro)
        .is_not_null()
        .and(col(cnpj_particip).is_not_null())
        .and(col(num_doc).is_not_null());

    let grupos: DataFrame = agrupar_periodos_por_chaves(&lazyframe, &chaves, filtro_das_chaves)?;

    let lf_result: LazyFrame = aplicar_glosa_de_periodos_multiplos(
        lazyframe,
        &grupos,
        &chaves,
        vec![
            lit("O Documento Fiscal de CNPJ"),
            col(cnpj_particip),
            lit("de número"),
            col(num_doc),
            lit("registrado em"),
            col(registro),
        ],
    )?;

    Ok((lf_result, grupos))
}

/// **Situation 06a:** Identifies Fiscal Documents (Keys) used across multiple accounting periods.
///
/// This analysis checks if the same unique access key (from EFD or NF-e) appears in different
/// months. According to Brazilian tax law, a credit should generally be claimed in the period
/// of the fiscal event, unless it is a formal extemporaneous credit.
///
/// Only credit operations are considered (see [`agrupar_periodos_por_chaves`]).
fn analisar_situacao06a(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let (lf_result, grupos) = detectar_situacao06a(lazyframe)?;
    relatar_periodos_multiplos(grupos, "dataframe_situacao06a.txt")?;
    Ok(lf_result)
}

/// **Situation 06b:** Identifies duplicated CNPJ and Document Number combinations used across multiple periods.
///
/// This analysis complements 06a by looking at the combination of the Participant's CNPJ
/// and the Document Number. This is useful for capturing documents that might not have
/// a standard electronic key or where the key format differs but the document identity
/// (Issuer + Number) remains the same.
///
/// Only credit operations are considered (see [`agrupar_periodos_por_chaves`]).
fn analisar_situacao06b(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let (lf_result, grupos) = detectar_situacao06b(lazyframe)?;
    relatar_periodos_multiplos(grupos, "dataframe_situacao06b.txt")?;
    Ok(lf_result)
}

/// **Situation 07:** Disallows credits on purchases for resale of monophasic goods.
///
/// Na tributação monofásica a contribuição é concentrada no fabricante ou importador;
/// a revenda não gera crédito (art. 3º, I, "b", da Lei nº 10.637/2002, que ressalva os
/// produtos de que tratam os §§ 1º e 1º-A do art. 2º, e dispositivo correspondente da
/// Lei nº 10.833/2003), independentemente das alíquotas destacadas no documento do fornecedor.
///
/// A antiga Situação 07 (frete de insumo desonerado) foi extinta: o frete é serviço tributado,
/// autônomo em relação ao insumo, e a Receita Federal admite o crédito
/// (art. 176, § 1º, XXIII, da IN RFB nº 2.121/2022, com a redação da IN RFB nº 2.264/2025; Solução de Consulta Cosit nº 90/2025).
fn analisar_situacao07(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");

    let situacao_07: Expr = filtro_de_aquisicoes_com_nfe()?.and(revenda_de_monofasico()?);

    println!("situacao_07: {situacao_07:?}\n");

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 07:"),
            lit("Bens sujeitos à tributação monofásica destinados à revenda."),
            lit(
                "O crédito é vedado, independentemente das alíquotas destacadas no documento do fornecedor",
            ),
            lit(
                "(art. 3º, I, “b”, da Lei nº 10.637/2002 e dispositivo correspondente da Lei nº 10.833/2003; arts. 60 e 160, II, “b”, e art. 173, § 3º, da IN RFB nº 2.121/2022):",
            ),
            col(INCIDENCIA_MONOFASICA),
            lit("&"),
        ],
        " ",
        true,
    );

    aplicar_situacao(lazyframe, situacao_07, mensagem, lit(0))
}

/// **Situation 08:** Freight on Sales involving internal transfers between company branches.
///
/// Based on PN Cosit 05/2018 and IN RFB 2121/2022.
fn analisar_situacao08(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let contabil: &str = coluna(Left, "contabil");

    let columns: Vec<&str> = vec![
        "CNPJ Base do Remetente", // Coluna auxiliar adicionada em fn adicionar_colunas_auxiliares()
        "CNPJ Base do Destinatário", // Coluna auxiliar adicionada em fn adicionar_colunas_auxiliares()
    ];

    let pattern: Expr = lit(r"(?i)Frete.*Venda"); // regex
    let frete_sobre_vendas: Expr = col(contabil).str().contains(pattern, false);

    // "CNPJ Base do Remetente" eq "CNPJ Base do Destinatário"
    let operacao_de_transferencia: Expr = equal(columns[0], columns[1]);

    let situacao_08: Expr = operacoes_de_credito()?
        .and(frete_sobre_vendas)
        .and(operacao_de_transferencia);

    println!("situacao_08: {situacao_08:?}\n");

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 08:"),
            lit("Frete sobre Vendas em Operações de Transferência ou Remessa."),
            lit(
                "Somente o frete na operação de venda gera crédito (art. 3º, IX, da Lei nº 10.833/2003); a transferência não é venda.",
            ),
            lit(
                "Conforme art. 176, § 2º, V, da IN RFB nº 2.121/2022, Parecer Normativo Cosit nº 5/2018 (item 56) e Súmula CARF nº 217:",
            ),
            lit("Não são considerados insumos os serviços de transporte de produtos"),
            lit("acabados realizados em ou entre estabelecimentos da pessoa jurídica."),
            lit("&"),
        ],
        " ",
        true,
    );

    let lf_result: LazyFrame = aplicar_situacao(lazyframe, situacao_08, mensagem, lit(0))?;

    Ok(lf_result)
}

/// **Situation 09:** Advertising and Marketing services (not considered essential inputs).
fn analisar_situacao09(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let item_descricao: &str = coluna(Left, "item_desc");
    let escri_contabil: &str = coluna(Left, "contabil");

    let padrao = r"(?i)Marketing|MKT|Propaganda|Veiculacao";

    let condicao1: Expr = contem(item_descricao, padrao);
    let condicao2: Expr = contem(escri_contabil, padrao);

    let situacao_09: Expr = operacoes_de_credito()?.and(condicao1.or(condicao2));

    println!("situacao_09: {situacao_09:?}\n");

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 09:"),
            lit("Despesas com Propaganda, Publicidade e Marketing."),
            lit(
                "Os gastos com Serviço de Propaganda e Marketing não são insumos geradores de crédito das Contribuições",
            ),
            lit(
                "segundo os critérios da essencialidade ou da relevância (art. 3º, II, das Leis nº 10.637/2002 e nº 10.833/2003;",
            ),
            lit(
                "STJ, REsp nº 1.221.170/PR, Tema 779; Parecer Normativo Cosit nº 5/2018, itens 8 e 18; art. 176, § 2º, XI, da IN RFB nº 2.121/2022).",
            ),
            lit("&"),
        ],
        " ",
        true,
    );

    let lf_result: LazyFrame = aplicar_situacao(lazyframe, situacao_09, mensagem, lit(0))?;

    Ok(lf_result)
}

/// **Situation 10:** Disallows credits on Nullification, Samples, Gifts or Return of Containers.
fn analisar_situacao10(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let origem_do_item: &str = coluna(Right, "origem"); // "Registro de Origem do Item : NF Item (Todos)"
    let descricao_cfop: &str = coluna(Right, "descricao_cfop");

    let pattern1: Expr = lit(r"(?i)CTe");
    let pattern2: Expr = lit(r"(?i)Anula|Amostra|Brinde|Vasilhame");
    let pattern3: Expr = lit(r"(?i)Simb|Venda|Compra|Export");

    let condicao1: Expr = col(origem_do_item).str().contains(pattern1, false);
    let condicao2: Expr = col(descricao_cfop).str().contains(pattern2, false);
    let condicao3: Expr = col(descricao_cfop).str().contains(pattern3, false);

    let situacao_10: Expr = operacoes_de_credito()?.and(condicao1).and(condicao2).and(
        condicao3.not(), // crédito válido: venda com retorno simbólico de mercadoria do armazém para a empresa.
    );

    println!("situacao_10: {situacao_10:?}\n");

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 10:"),
            lit("Anulação ou Amostras e Brindes ou Retorno de Vasilhame."),
            lit("Ver coluna <Descrição CFOP : NF Item (Todos)>."),
            lit(
                "Sem aquisição para revenda ou utilização como insumo não há base para o crédito (art. 3º, I e II, e § 1º, I, das Leis nº 10.637/2002 e nº 10.833/2003).",
            ),
            lit("&"),
        ],
        " ",
        true,
    );

    let lf_result: LazyFrame = aplicar_situacao(lazyframe, situacao_10, mensagem, lit(0))?;

    Ok(lf_result)
}

/// **Situation 11:** Labor-related activities (Food, Clothing, Transport for workers).
fn analisar_situacao11(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let item_descricao: &str = coluna(Left, "item_desc");
    let escri_contabil: &str = coluna(Left, "contabil");

    let padrao = r"(?i)Vale (Refeicao|Alimentacao)|Seguro (de )?(Vida|Saude)|Plano de Saude";

    let condicao1: Expr = contem(item_descricao, padrao);
    let condicao2: Expr = contem(escri_contabil, padrao);

    let situacao_11: Expr = operacoes_de_credito()?.and(condicao1.or(condicao2));

    println!("situacao_11: {situacao_11:?}\n");

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 11:"),
            lit("Atividades da Mão de Obra."),
            lit(
                "Conforme art. 176, § 2º, VI, da IN RFB nº 2.121/2022, Parecer Normativo Cosit nº 5/2018 (itens 133 e 168, “i”) e art. 3º, II e X, das Leis nº 10.637/2002 e nº 10.833/2003,",
            ),
            lit(
                "ressalvada a prestadora de serviços de limpeza, conservação e manutenção (art. 3º, X), não são considerados insumos os itens destinados",
            ),
            lit(
                "a viabilizar a atividade da mão de obra empregada pela pessoa jurídica em qualquer de suas áreas, inclusive em",
            ),
            lit(
                "seu processo de produção de bens ou de prestação de serviços, tais como alimentação, vestimenta, cursos, plano de saúde e seguro de vida.",
            ),
            lit("&"),
        ],
        " ",
        true,
    );

    let lf_result: LazyFrame = aplicar_situacao(lazyframe, situacao_11, mensagem, lit(0))?;

    Ok(lf_result)
}

/// Chaves de acesso FICTÍCIAS de documentos fiscais inexistentes (somente exemplo).
///
/// Chaves reais de documentos fiscais são dados sigilosos: nunca as versione neste repositório.
const CHAVES_DE_DOCUMENTOS_INEXISTENTES: [&str; 4] = [
    // CTe:
    "12345678901234567890123456789012345678901234",
    "01234567890123456789012345678901234567890123",
    "90123456789012345678901234567890123456789012",
    "89012345678901234567890123456789012345678901",
];

/// **Situation 12:** Checks for non-existent Document Keys.
fn analisar_situacao12(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let chave: &str = coluna(Left, "chave"); // "Chave do Documento"

    let series: Series = CHAVES_DE_DOCUMENTOS_INEXISTENTES
        .iter()
        .map(|doc| doc.to_string())
        .collect();

    let literal_series: Expr = series.to_list_expr()?;

    let chave_inexistente: Expr = col(chave).is_in(literal_series, true);

    let situacao_12: Expr = operacoes_de_credito()?.and(chave_inexistente);

    println!("situacao_12: {situacao_12:?}\n");

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 12:"),
            lit(
                "Documento Fiscal inexistente conforme www.nfe.fazenda.gov.br ou www.cte.fazenda.gov.br",
            ),
            lit("&"),
        ],
        " ",
        true,
    );

    aplicar_situacao(lazyframe, situacao_12, mensagem, lit(0))
}

#[allow(dead_code)]
fn analisar_situacao13(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let num_linha: &str = coluna(Left, "num_linha"); // "Linhas"

    let series: Series = [
        95217, 95222, 95223, 95225, 105758, 116292, 116294, 116575, 127290, 127291, 127292, 137505,
        147797, 157909, 157914, 168540, 178655, 188135, 188136, 188140, 188141, 196421, 197989,
        199430, 199913, 201399, 202588, 203362, 203832, 203833, 203836, 204524, 204570, 205051,
        206238, 206249, 206253, 207449, 208792, 210039, 211260, 212538, 213786, 213787, 213788,
        215102,
    ]
    .iter()
    .collect();

    let literal_series: Expr = series.to_list_expr()?;

    let linhas: Expr = col(num_linha).is_in(literal_series, true);

    let situacao_13: Expr = operacoes_de_credito()?.and(linhas);

    println!("situacao_13: {situacao_13:?}\n");

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 13:"),
            lit("Créditos Estornados, conforme respostas do Contribuinte às Intimações Fiscais."),
            lit("&"),
        ],
        " ",
        true,
    );

    let lf_result: LazyFrame = aplicar_situacao(lazyframe, situacao_13, mensagem, lit(0))?;

    Ok(lf_result)
}

#[allow(dead_code)]
fn analisar_situacao14(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let item_tipo: &str = coluna(Left, "item_tipo");
    let escri_contabil: &str = coluna(Left, "contabil");

    let padrao = r"(?i)Embalage(m|ns)";

    let condicao1: Expr = contem(item_tipo, padrao);
    let condicao2: Expr = contem(escri_contabil, padrao);

    let situacao_14: Expr = operacoes_de_credito()?.and(condicao1.and(condicao2));

    println!("situacao_14: {situacao_14:?}\n");

    /*
    PARECER NORMATIVO Nº 5, DE 17 DE DEZEMBRO DE 2018

    2. INEXISTÊNCIA DE INSUMOS NA ATIVIDADE COMERCIAL

    42.Em razão disso, exemplificativamente, não constituem insumos geradores de créditos para pessoas jurídicas
    dedicadas à atividade de revenda de bens: a) combustíveis e lubrificantes utilizados em veículos próprios de entrega de
    mercadorias2; b) transporte de mercadorias entre centros de distribuição próprios; c) embalagens para transporte das mercadorias;
    etc.

    5. GASTOS POSTERIORES À FINALIZAÇÃO DO PROCESSO DE PRODUÇÃO OU DE PRESTAÇÃO

    56.Destarte, exemplificativamente não podem ser considerados insumos gastos com transporte (frete) de produtos
    acabados (mercadorias) de produção própria entre estabelecimentos da pessoa jurídica, para centros de distribuição ou para entrega
    direta ao adquirente6, como: a) combustíveis utilizados em frota própria de veículos; b) embalagens para transporte de mercadorias
    acabadas; c) contratação de transportadoras.
    */

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 14:"),
            lit("Embalagens."),
            lit(
                "Conforme Parecer Normativo Cosit nº 5/2018 (itens 41 e 42) e art. 176, § 2º, II, da IN RFB nº 2.121/2022,",
            ),
            lit("não constituem insumos geradores de créditos para pessoas jurídicas"),
            lit("dedicadas à atividade de revenda de bens:"),
            lit("c) embalagens para transporte das mercadorias;"),
            lit("&"),
        ],
        " ",
        true,
    );

    let lf_result: LazyFrame = aplicar_situacao(lazyframe, situacao_14, mensagem, lit(0))?;

    Ok(lf_result)
}

/// Somente os dígitos de uma coluna de texto (CNPJ, NCM etc.).
fn somente_digitos(nome: &str) -> Expr {
    col(nome).str().replace_all(lit(r"\D"), lit(""), false)
}

/// Prefixos de NCM (posição) de mercadorias sujeitas à substituição tributária
/// das contribuições: cigarros e cigarrilhas (2402) e motocicletas (8711).
const NCM_SUBSTITUICAO_TRIBUTARIA: [&str; 2] = ["2402", "8711"];

/// O participante da operação é o próprio estabelecimento declarante?
///
/// Compara apenas os dígitos dos CNPJs (ignora pontuação).
fn participante_e_o_proprio_contribuinte() -> Expr {
    let contribuinte_cnpj: &str = coluna(Left, "contribuinte_cnpj"); // "CNPJ dos Estabelecimentos do Contribuinte"
    let cnpj_particip: &str = coluna(Left, "cnpj_particip"); // "CNPJ do Participante"

    col(contribuinte_cnpj)
        .is_not_null()
        .and(col(cnpj_particip).is_not_null())
        .and(somente_digitos(cnpj_particip).neq(lit("")))
        .and(somente_digitos(contribuinte_cnpj).eq(somente_digitos(cnpj_particip)))
}

/// O NCM (somente dígitos) começa por algum prefixo de [`NCM_SUBSTITUICAO_TRIBUTARIA`]?
fn ncm_sujeito_a_substituicao_tributaria() -> Expr {
    let ncm: &str = coluna(Left, "ncm"); // "Código NCM"
    let padrao: String = format!("^(?:{})", NCM_SUBSTITUICAO_TRIBUTARIA.join("|"));

    col(ncm)
        .is_not_null()
        .and(somente_digitos(ncm).str().contains(lit(padrao), false))
}

/// **Situation 15:** Disallows credits when the operation's participant is the taxpayer itself.
///
/// O crédito pressupõe aquisição de bem ou serviço de pessoa jurídica domiciliada no País
/// (art. 3º, § 3º, I, das Leis nº 10.637/2002 e nº 10.833/2003); a operação com o próprio contribuinte
/// não é aquisição de terceiro.
fn analisar_situacao15(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let cnpj_particip: &str = coluna(Left, "cnpj_particip");
    let num_doc: &str = coluna(Left, "num_doc");

    let situacao_15: Expr = operacoes_de_credito()?
        .and(participante_e_o_proprio_contribuinte())
        .and(col(num_doc).is_null());

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 15:"),
            lit("Participante da operação é o próprio contribuinte."),
            lit("O CNPJ do participante"),
            col(cnpj_particip),
            lit("é igual ao CNPJ do estabelecimento declarante."),
            lit("Além disto,"),
            lit(num_doc),
            lit("não foi informado."),
            lit("&"),
        ],
        " ",
        true,
    );

    aplicar_situacao(lazyframe, situacao_15, mensagem, lit(0))
}

/// **Situation 16:** Disallows credits on purchases for resale of goods subject to tax substitution.
///
/// A revenda de motocicletas (NCM 8711) e de cigarros e cigarrilhas (NCM 2402) é tributada por substituição
/// tributária: o fabricante ou importador recolhe a contribuição como substituto (arts. 15 e 16 da IN RFB nº 2.121/2022).
/// Não há crédito na aquisição para revenda (art. 160, II, "a", da IN RFB nº 2.121/2022; art. 3º, I, das Leis nº 10.637/2002 e nº 10.833/2003).
/// A Situação 03 não alcança estas linhas (sem sobreposição).
///
/// A identificação é feita pelo prefixo do NCM ([`NCM_SUBSTITUICAO_TRIBUTARIA`])
/// e pela natureza "01 - Aquisição de Bens para Revenda".
fn analisar_situacao16(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let ncm: &str = coluna(Left, "ncm");

    let situacao_16: Expr = operacoes_de_credito()?.and(revenda_de_substituicao_tributaria()?);

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 16:"),
            lit("Aquisição para revenda de mercadoria sujeita à substituição tributária."),
            lit("O NCM"),
            col(ncm),
            lit(
                "refere-se a mercadoria cuja revenda é tributada por substituição tributária, com a contribuição exigida na origem,",
            ),
            lit(
                "sem direito a crédito na aquisição para revenda (art. 3º, I, das Leis nº 10.637/2002 e nº 10.833/2003; art. 160, II, “a”, e arts. 15 e 16 da IN RFB nº 2.121/2022).",
            ),
            lit("&"),
        ],
        " ",
        true,
    );

    aplicar_situacao(lazyframe, situacao_16, mensagem, lit(0))
}

/// Helper function to update the 'glosar' message column and reset 'valor_bc' if a condition is met.
fn aplicar_situacao(
    lazyframe: LazyFrame,
    situacao: Expr,
    mensagem: Expr,
    new_value: Expr,
) -> JoinResult<LazyFrame> {
    let glosar: &str = coluna(Middle, "glosar");
    let valor_bc: &str = coluna(Left, "valor_bc");

    let lf_result: LazyFrame = lazyframe
        .with_column(
            when(situacao.clone())
                .then(mensagem)
                .otherwise(col(glosar))
                .alias(glosar),
        )
        .with_column(
            when(situacao)
                .then(new_value)
                .otherwise(col(valor_bc))
                .alias(valor_bc),
        );

    Ok(lf_result)
}

//----------------------------------------------------------------------------//
//                                   Tests                                    //
//----------------------------------------------------------------------------//

/// Run tests with:
/// cargo test -- --show-output tests_slice_list
#[cfg(test)]
#[path = "tests/slice_list.rs"]
mod tests_slice_list;

/// Run tests with:
/// cargo test -- --show-output tests_situacao06
#[cfg(test)]
#[path = "tests/situacao06.rs"]
mod tests_situacao06;

/// Run tests with:
/// cargo test -- --show-output tests_situacoes_15_e_16
#[cfg(test)]
#[path = "tests/situacoes_15_e_16.rs"]
mod tests_situacoes_15_e_16;

/// Run tests with:
/// cargo test -- --show-output tests_situacoes_02_03_e_07
#[cfg(test)]
#[path = "tests/situacoes_02_03_e_07.rs"]
mod tests_situacoes_02_03_e_07;

/// Run tests with:
/// cargo test -- --show-output tests_situacao11
#[cfg(test)]
#[path = "tests/situacao11.rs"]
mod tests_situacao11;

/// Run tests with:
/// cargo test -- --show-output tests_situacao12
#[cfg(test)]
#[path = "tests/situacao12.rs"]
mod tests_situacao12;

/// Run tests with:
/// cargo test -- --show-output tests_glosar_base_de_calculo
#[cfg(test)]
#[path = "tests/glosar_base_de_calculo.rs"]
mod tests_glosar_base_de_calculo;

/// Run tests with:
/// cargo test -- --show-output tests_glosar_safeguards
#[cfg(test)]
#[path = "tests/glosar_safeguards.rs"]
mod tests_glosar_safeguards;
