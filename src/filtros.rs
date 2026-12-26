use crate::{
    Arguments, JoinResult,
    Side::{Left, Right},
    ToLiteralListExpr, coluna, get_cnpj_base_expr,
};

use claudiofsr_lib::{
    CFOP_DE_EXPORTACAO, CFOP_VENDA_DE_IMOBILIZADO, CODIGO_DA_NATUREZA_BC, CST_CREDITO,
    CST_CREDITO_BASICO, CST_RECEITA_BRUTA, CSTS_NAO_TRIBUTADOS, PATTERN,
};

use polars::prelude::*;

/// Check if the columns are the same
pub fn equal(col_a: &str, col_b: &str) -> Expr {
    // Uma das colunas com campos não nulos!!!
    col(col_a)
        .is_not_null()
        .and(col(col_b).is_not_null()) // it is not necessary?
        .and(col(col_a).eq(col(col_b)))
}

/// Check if the columns are different
pub fn unequal(col_a: &str, col_b: &str) -> Expr {
    col(col_a)
        .is_not_null()
        .and(col(col_b).is_not_null())
        .and(col(col_a).neq(col(col_b)))
}

/// Expressão booleana: a coluna `nome` não é nula e pertence a `valores`.
///
/// Único ponto de construção das expressões do tipo "coluna em lista".
pub fn coluna_em<T>(nome: &str, valores: impl IntoIterator<Item = T>) -> PolarsResult<Expr>
where
    u32: From<T>,
{
    let lista: Expr = get_series(valores).to_list_expr()?;
    Ok(col(nome).is_not_null().and(col(nome).is_in(lista, true)))
}

/// Tolerância (ponto flutuante) usada na comparação de alíquotas.
const TOLERANCIA_DE_ALIQUOTA: f64 = 0.0001;

/// Alíquotas de PIS/PASEP e de COFINS (em percentual) das colunas informadas iguais aos valores esperados.
///
/// Evita falhas silenciosas de precisão de ponto flutuante (f64):
/// `|valor_lido - valor_esperado| < 0.0001`.
pub fn aliquotas_iguais_em(coluna_pis: &str, coluna_cofins: &str, pis: f64, cofins: f64) -> Expr {
    let igual_a = |nome: &str, esperado: f64| {
        col(nome).is_not_null().and(
            (col(nome) - lit(esperado))
                .abs()
                .lt(lit(TOLERANCIA_DE_ALIQUOTA)),
        )
    };

    igual_a(coluna_pis, pis).and(igual_a(coluna_cofins, cofins))
}

/// Alíquotas reduzidas a 10% da alíquota padrão (LC nº 224/2025, desde 01/04/2026) em
/// produtos antes sujeitos à alíquota zero: 0,165% e 0,76% (não cumulativo) ou 0,065% e 0,30% (cumulativo).
///
/// O adquirente não pode apropriar créditos sobre essa incidência (art. 4º, § 7º, da LC nº 224/2025).
pub fn aliquotas_reduzidas_lc_224(coluna_pis: &str, coluna_cofins: &str) -> Expr {
    aliquotas_iguais_em(coluna_pis, coluna_cofins, 0.165, 0.76).or(aliquotas_iguais_em(
        coluna_pis,
        coluna_cofins,
        0.065,
        0.30,
    ))
}

/// Alíquotas de PIS/PASEP e de COFINS iguais aos valores esperados (em percentual).
///
/// Evita falhas silenciosas de precisão de ponto flutuante (f64):
/// `|valor_lido - valor_esperado| < 0.0001`.
fn aliquotas_iguais(pis: f64, cofins: f64) -> Expr {
    aliquotas_iguais_em(
        coluna(Left, "aliq_pis"),
        coluna(Left, "aliq_cof"),
        pis,
        cofins,
    )
}

/// Operações de Crédito
pub fn operacoes_de_credito() -> PolarsResult<Expr> {
    let expr = operacoes_de_entrada_ou_saida()?
        .and(cst_50_a_66()?)
        .and(codigo_nat_01_a_18()?);
    Ok(expr)
}

/// Filtrar ReceitaBrutaTotal não Nula
///
/// Evitar divisão por Zero
pub fn receita_nao_nula() -> Expr {
    col("ReceitaBrutaTotal")
        .is_not_null()
        .and(col("ReceitaBrutaTotal").neq(lit(0)))
}

/// Entre as opções da coluna "tipo_operacao":
///
/// 1: Entrada, 2: Saída, 3 e 4: Ajustes, 5 e 6: Descontos, 7: Detalhamento.
///
/// Operações de Entrada ou Saída: `[1, 2]`
pub fn operacoes_de_entrada_ou_saida() -> PolarsResult<Expr> {
    operacoes([1, 2])
}

/// Entre as opções da coluna "tipo_operacao":
///
/// 1: Entrada, 2: Saída, 3 e 4: Ajustes, 5 e 6: Descontos, 7: Detalhamento.
///
/// Operações Entrada: `[1]`
pub fn operacoes_de_entrada() -> PolarsResult<Expr> {
    operacoes([1])
}

/// Entre as opções da coluna "tipo_operacao":
///
/// 1: Entrada, 2: Saída, 3 e 4: Ajustes, 5 e 6: Descontos, 7: Detalhamento.
///
/// Operações Saída: `[2]`
pub fn operacoes_de_saida() -> PolarsResult<Expr> {
    operacoes([2])
}

/// Entre as opções da coluna "tipo_operacao":
///
/// 1: Entrada, 2: Saída, 3 e 4: Ajustes, 5 e 6: Descontos, 7: Detalhamento.
///
/// Operações de Ajustes: `[3, 4]`
///
/// Operações de Descontos: `[5, 6]`
pub fn operacoes_de_ajustes_ou_descontos() -> PolarsResult<Expr> {
    operacoes([3, 4, 5, 6])
}

/// Entre as opções da coluna "tipo_operacao":
///
/// 1: Entrada, 2: Saída, 3 e 4: Ajustes, 5 e 6: Descontos, 7: Detalhamento.
///
/// Operações de Entrada ou Saída: `[1, 2]`
///
/// Operações Saída: `[2]`
///
/// Operações de Ajustes: `[3, 4]`
///
/// Operações de Descontos: `[5, 6]`
///
/// E demais opções.
fn operacoes(range: impl IntoIterator<Item = u32>) -> PolarsResult<Expr> {
    coluna_em(coluna(Left, "tipo_operacao"), range)
}

/// CST de Receita Bruta (Saídas):
///
/// CST de Receita Bruta Cumulativa e Receita Bruta Não Cumulativa.
///
/// Intervalo de CST: valores entre 1 a 9 e 49.
pub fn cst_de_receita_bruta() -> PolarsResult<Expr> {
    csts(CST_RECEITA_BRUTA)
}

/// CSTs de Operações de Saída Não Tributadas
///
/// CST: [4, 6, 7, 8, 9, 49]
pub fn csts_nao_tributados() -> PolarsResult<Expr> {
    csts(CSTS_NAO_TRIBUTADOS)
}

/// CST com direito ao desconto de crédito das Contribuições:
///
/// Intervalo de CST: valores entre 50 a 56 ou 60 a 66.
pub fn cst_50_a_66() -> PolarsResult<Expr> {
    csts(CST_CREDITO)
}

/// CST com direito ao desconto de crédito das Contribuições,
///
/// com exceção dos Créditos Presumidos (CST entre 60 e 66).
///
/// Intervalo de CST: valores entre 50 a 56.
pub fn cst_50_a_56() -> PolarsResult<Expr> {
    csts(CST_CREDITO_BASICO)
}

/// Códigos de Situação Tributária (CST)
///
/// Intervalo de CST válidos: valores entre 1 a 99.
pub fn csts<T>(range: impl IntoIterator<Item = T>) -> PolarsResult<Expr>
where
    u32: From<T>,
{
    coluna_em(coluna(Left, "cst"), range)
}

/**
Get series from array
```
use polars::error::PolarsResult;
use join_with_assignments::get_series;

fn new_series() -> PolarsResult<()> {

    let array: [u32; 4] = [1, 5, 8, 9];
    let series = get_series(array);

    // How do I avoid unwrap when converting a vector of Options or Results to only the successful values?
    // https://stackoverflow.com/questions/36020110/how-do-i-avoid-unwrap-when-converting-a-vector-of-options-or-results-to-only-the
    // vec.into_iter().flatten().collect()

    let values: Vec<u32> = series
        .u32()?
        .iter()
        .flatten()
        .collect();

    assert_eq!(
        values,
        vec![1, 5, 8, 9]
    );

    Ok(())
}
```
*/
pub fn get_series<T>(range: impl IntoIterator<Item = T>) -> Series
where
    u32: From<T>,
{
    range.into_iter().map(u32::from).collect()
}

/// Código da Natureza da Base de Cálculo dos Créditos:
///
/// valores entre 1 a 18.
fn codigo_nat_01_a_18() -> PolarsResult<Expr> {
    coluna_em(coluna(Left, "natureza"), CODIGO_DA_NATUREZA_BC)
}

/// Código da Natureza da Base de Cálculo dos Créditos:
///
/// 01 - Aquisição de Bens para Revenda
pub fn codigo_nat_01() -> PolarsResult<Expr> {
    coluna_em(coluna(Left, "natureza"), [1u32])
}

/// Revenda (natureza 01) rateada ou vinculada à receita não tributada: CSTs sem exportação,
/// reclassificados na auditoria para o CST 50.
pub const CST_DE_REVENDA_PARA_50: [u16; 2] = [51, 53];

/// Idem, para os CSTs com exportação, reclassificados para o CST 54.
pub const CST_DE_REVENDA_PARA_54: [u16; 2] = [55, 56];

/// CSTs de saída com tributação das contribuições.
const CST_DE_SAIDA_TRIBUTADA: [u16; 3] = [1, 2, 3];

/// CSTs de saída sem pagamento: monofásica, substituição tributária, alíquota zero, isenção,
/// sem incidência e suspensão.
const CST_DE_SAIDA_SEM_PAGAMENTO: [u16; 6] = [4, 5, 6, 7, 8, 9];

/// Há, na EFD, saída do mesmo contribuinte (CNPJ Base) e NCM que satisfaz a `condicao`?
fn ha_saida_do_mesmo_ncm(condicao: Expr) -> PolarsResult<Expr> {
    let contribuinte: Expr = get_cnpj_base_expr(coluna(Left, "contribuinte_cnpj"));

    operacoes_de_saida()?
        .and(condicao)
        .fill_null(lit(false))
        .any(true)
        .over([contribuinte, col(coluna(Left, "ncm"))])
}

/// Bem para revenda (natureza 01) rateado para a receita não tributada cujas saídas, pela EFD,
/// são tributadas: há saída tributada do mesmo NCM e nenhuma sem pagamento (art. 17 da Lei
/// nº 11.033/2004 preserva o vínculo nesses casos). Sem saída identificada, nada muda.
///
/// No CST 55 ou 56 a exportação (que passa ao CST 54) não impede a reclassificação.
///
/// A avaliação usa todas as linhas: aplicar **antes** de qualquer filtro de linhas.
pub fn revenda_reclassificavel() -> PolarsResult<Expr> {
    let sem_pagamento: Expr = csts(CST_DE_SAIDA_SEM_PAGAMENTO)?;
    let exportacao: Expr = cfop_de_exportacao_restritivo()?.fill_null(lit(false));

    let tributada: Expr = ha_saida_do_mesmo_ncm(csts(CST_DE_SAIDA_TRIBUTADA)?)?;
    let desonerada: Expr = ha_saida_do_mesmo_ncm(sem_pagamento.clone())?;
    let desonerada_no_pais: Expr = ha_saida_do_mesmo_ncm(sem_pagamento.and(exportacao.not()))?;

    let para_50: Expr = csts(CST_DE_REVENDA_PARA_50)?.and(desonerada.not());
    let para_54: Expr = csts(CST_DE_REVENDA_PARA_54)?.and(desonerada_no_pais.not());

    Ok(codigo_nat_01()?
        .and(col(coluna(Left, "ncm")).is_not_null())
        .and(tributada)
        .and(para_50.or(para_54)))
}

/**
CFOP de Exportacao:

. Grupo 7:
    valores entre 7000 e 7999;

. Fim específico de exportação.
*/
pub fn cfop_de_exportacao_restritivo() -> PolarsResult<Expr> {
    coluna_em(coluna(Left, "cfop"), CFOP_DE_EXPORTACAO)
}

/**
CFOP de Exportacao:

. Grupo 7:
    valores entre 7000 e 7999;

. Fim específico de exportação.
*/
pub fn cfop_de_exportacao_expansivo() -> PolarsResult<Expr> {
    let cfop: &str = coluna(Left, "cfop");
    Ok(col(cfop).is_null().or(cfop_de_exportacao_restritivo()?))
}

pub fn venda_de_imobilizado() -> PolarsResult<Expr> {
    coluna_em(coluna(Left, "cfop"), CFOP_VENDA_DE_IMOBILIZADO)
}

/**
Receitas Não Operacionais (outras receitas):
são aquelas decorrentes de transações não incluídas nas atividades
principais ou acessórias que constituam objeto da empresa.

Receita Bruta:
receitas das atividades principais ou acessórias oriundas
da venda de produtos e da prestação de serviços.

Esta é uma lista com possíveis Receitas Não Operacionais
a depender das atividades que constituam objeto da empresa.
*/
pub fn descricao_de_outras_receitas() -> Expr {
    let pattern: Expr = lit(PATTERN);

    let item_desc: &str = coluna(Left, "item_desc"); // "Descrição do Item"
    let contabil: &str = coluna(Left, "contabil"); // "Escrituração Contábil: Nome da Conta"
    let informacao: &str = coluna(Left, "informacao"); // "Informação Complementar do Documento Fiscal"

    // Check if this column of strings contains a Regex.
    // fn contains(self, pat: Expr, strict: bool)
    // see polars-plan-0.33.2/src/dsl/string.rs

    let descricao_do_item: Expr = col(item_desc)
        .is_not_null()
        .and(col(item_desc).str().contains(pattern.clone(), false));
    let escritur_contabil: Expr = col(contabil)
        .is_not_null()
        .and(col(contabil).str().contains(pattern.clone(), false));
    let info_complementar: Expr = col(informacao)
        .is_not_null()
        .and(col(informacao).str().contains(pattern, false));

    descricao_do_item
        .or(escritur_contabil)
        .or(info_complementar)
}

/// Alíquota de Receita Financeira
///
/// Indicativo de Outras Receitas
///
/// Alíquota de PIS/PASEP = 0,65%
///
/// Alíquota de COFINS = 4,00%
pub fn aliquota_de_receita_financeira() -> Expr {
    aliquotas_iguais(0.65, 4.0)
}

/// Alíquota de Receita Bruta Cumulativa
///
/// Alíquota de PIS/PASEP = 0,65%
///
/// Alíquota de COFINS = 3,00%
///
/// Evita falhas silenciosas de precisão de ponto flutuante (f64) aplicando uma
/// tolerância de 0.0001 para as alíquotas de PIS (0,65%) e COFINS (3,00%).
pub fn aliquota_de_receita_cumulativa() -> Expr {
    aliquotas_iguais(0.65, 3.0)
}

/// Insumos com direito ao desconto de crédito das Contribuições
pub fn entrada_de_credito() -> PolarsResult<Expr> {
    let tipo_de_credito: &str = coluna(Left, "tipo_cred");
    let aliquota_de_pis: &str = coluna(Left, "aliq_pis"); // "Alíquota de PIS/PASEP (em percentual)"
    let aliquota_de_cof: &str = coluna(Left, "aliq_cof"); // "Alíquota de COFINS (em percentual)"

    let expr = operacoes_de_entrada()? // 1: Entrada
        .and(col(tipo_de_credito).is_not_null())
        .and(col(aliquota_de_pis).is_not_null())
        .and(col(aliquota_de_cof).is_not_null())
        .and(cst_50_a_66()?)
        .and(codigo_nat_01_a_18()?);

    Ok(expr)
}

/**
Receita Bruta

A Receita Bruta compreende:

I - o produto da venda de bens nas operações de conta própria;

II - o preço da prestação de serviços em geral;

III - o resultado auferido nas operações de conta alheia; e

IV - as receitas da atividade ou objeto principal da pessoa jurídica não compreendidas nos incisos I a III.

Legislação:

art. 12 do Decreto-Lei nº 1.598/1977 (legislação do Imposto sobre a Renda (IR))

art. 3º da Lei nº 9.715/1998

Em geral, não integram o cálculo da Receita Bruta:

Venda de Ativo Imobilizado (CFOP 5551, 6551 e 7551),

Receitas Financeiras,

Receitas de Variação Cambial,

Descontos Financeiros,

Juros sobre Recebimento ou Juros sobre Capital Próprio,

Hedge,

Receitas de Aluguéis de bens móveis e imóveis,

entre outras.
*/
pub fn saida_de_receita_bruta() -> PolarsResult<Expr> {
    let expr = operacoes_de_saida()? // 2: Saída
        .and(cst_de_receita_bruta()?)
        .and(venda_de_imobilizado()?.not())
        .and(aliquota_de_receita_financeira().not())
        .and(descricao_de_outras_receitas().not());

    Ok(expr)
}

/**
A Receita Bruta é composta por:

1. Receita Bruta Cumulativa
2. Receita Bruta Não Cumulativa

A Receita Bruta Cumulativa é identificada pelas alíquotas de pis = 0,65% e cofins = 3,0%.
*/
pub fn receita_bruta_nao_cumulativa() -> PolarsResult<Expr> {
    let expr = saida_de_receita_bruta()?.and(aliquota_de_receita_cumulativa().not());
    Ok(expr)
}

/**
A Receita Bruta é composta por:

1. Receita Bruta Cumulativa
2. Receita Bruta Não Cumulativa

A Receita Bruta Cumulativa é identificada pelas alíquotas de pis = 0,65% e cofins = 3,0%.
*/
pub fn receita_bruta_cumulativa() -> PolarsResult<Expr> {
    let expr = saida_de_receita_bruta()?.and(aliquota_de_receita_cumulativa());
    Ok(expr)
}

// Retain only credit entries (50 <= CST <= 66)
pub fn apply_filter(data_frame: DataFrame, args: &Arguments) -> PolarsResult<DataFrame> {
    // Opções da coluna "tipo_operacao":
    // 1: Entrada, 2: Saída, 3 e 4: Ajustes, 5 e 6: Descontos, 7: Detalhamento.
    // let tipo_operacao: &str = coluna(Left, "tipo_operacao");

    if let Some(true) = args.operacoes_de_creditos {
        data_frame
            .lazy()
            .filter(entrada_de_credito()?.or(operacoes_de_entrada_ou_saida()?.not()))
            .collect()
    } else if let Some(true) = args.excluir_saidas {
        data_frame
            .lazy()
            .filter(operacoes_de_saida()?.not())
            .collect()
    } else {
        Ok(data_frame)
    }
}

//----------------------------------------------------------------------------//
//                     Filtros das glosas (documentos e CFOP)                 //
//----------------------------------------------------------------------------//

/// CFOP de Armazenagem de mercadoria
pub(crate) const CFOP_DE_ARMAZENAGEM: [i32; 10] =
    [5905, 5907, 5923, 5934, 5949, 6905, 6907, 6923, 6934, 6949];

/// CFOP de Industrialização por encomenda
pub(crate) const CFOP_DE_INDUSTRIALIZACAO: [i32; 8] =
    [1124, 1125, 2124, 2125, 5124, 5125, 6124, 6125];

/// Naturezas cujo crédito não decorre de documento do mês: depreciação e amortização
/// (09 a 11) e estoque de abertura (18).
const NATUREZAS_SEM_DOCUMENTO_DO_MES: [u32; 4] = [9, 10, 11, 18];

/// Checks if the tax regime (CRT) belongs to 'Simples Nacional' or MEI (1 or 4).
///
/// Código de Regime Tributário (CRT) igual a 1 ou 4 com direito a crédito
///
/// Returns a boolean Expression.
pub(crate) fn optante_do_simples_nacional_ou_mei() -> JoinResult<Expr> {
    let regime_tributario: &str = coluna(Right, "regime_tributario"); // "CRT : NF (Todos)"

    // Verifica se o valor está na lista [1, 4]
    Ok(coluna_em(regime_tributario, [1u32, 4])?)
}

/// CFOPs relacionados a Serviços de Armazenagem ou Industrialização por encomenda.
///
/// Estes serviços são insumos com direito a crédito das Contribuições
/// e devem ser excluídos das glosas.
pub(crate) fn expr_cfop_de_insumos(cfop: &str) -> PolarsResult<Expr> {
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
pub(crate) fn contem(coluna: &str, padrao: &str) -> Expr {
    col(coluna).str().contains(lit(padrao.to_string()), false)
}

/// O item pareado provém de uma NFe.
pub(crate) fn origem_nfe() -> Expr {
    contem(coluna(Right, "origem"), r"(?i)NFe")
}

/// A descrição do item ou a conta contábil contém o padrão (regex).
pub(crate) fn item_ou_conta_contem(padrao: &str) -> Expr {
    contem(coluna(Left, "item_desc"), padrao).or(contem(coluna(Left, "contabil"), padrao))
}

/// CFOP de entrada da EFD, interno ou interestadual, terminado em um dos `finais`.
pub(crate) fn cfop_de_entrada_em(finais: &[u32]) -> PolarsResult<Expr> {
    let cfops = finais.iter().flat_map(|&fim| [1000 + fim, 2000 + fim]);
    coluna_em(coluna(Left, "cfop"), cfops)
}

/// CFOP de importação (3000 a 3999).
pub(crate) fn operacao_de_importacao() -> Expr {
    let cfop: &str = coluna(Left, "cfop");

    col(cfop)
        .gt_eq(lit(3000))
        .and(col(cfop).lt(lit(4000)))
        .fill_null(lit(false))
}

/// Aquisição de bens para revenda (natureza 01) ou utilizados como insumo (natureza 02).
pub(crate) fn aquisicao_de_bens() -> PolarsResult<Expr> {
    coluna_em(coluna(Left, "natureza"), [1u32, 2])
}

/// Devolução de vendas (natureza 12): o crédito não depende de aquisição de terceiro.
pub(crate) fn devolucao_de_venda() -> PolarsResult<Expr> {
    coluna_em(coluna(Left, "natureza"), [12u32])
}

/// Exclui devoluções de vendas e importações: restam as aquisições no País.
pub(crate) fn aquisicao_no_pais() -> PolarsResult<Expr> {
    Ok(devolucao_de_venda()?
        .not()
        .and(operacao_de_importacao().not()))
}

/// Crédito básico (CST 50 a 56) sobre bens adquiridos no mercado interno.
pub(crate) fn credito_sobre_bens_no_mercado_interno() -> PolarsResult<Expr> {
    Ok(operacoes_de_credito()?
        .and(cst_50_a_56()?)
        .and(aquisicao_de_bens()?)
        .and(operacao_de_importacao().not()))
}

/// Natureza cujo crédito não decorre de documento emitido no mês
/// (depreciação, amortização e estoque de abertura).
pub(crate) fn natureza_sem_documento() -> PolarsResult<Expr> {
    coluna_em(coluna(Left, "natureza"), NATUREZAS_SEM_DOCUMENTO_DO_MES)
}

/// Data do documento: a da NFe pareada e, na falta dela, a declarada na EFD.
pub(crate) fn data_do_documento() -> PolarsResult<Expr> {
    let dia_emissao: &str = coluna(Right, "dia_emissao"); // "Dia da Emissão : NF Item (Todos)"
    let data_emissao: &str = coluna(Left, "data_emissao"); // "Data da Emissão do Documento Fiscal"

    let sem_documento_do_mes: Expr = natureza_sem_documento()?;

    Ok(coalesce(&[
        col(dia_emissao),
        when(sem_documento_do_mes.not())
            .then(col(data_emissao))
            .otherwise(lit(NULL)),
    ]))
}

//----------------------------------------------------------------------------//
//                                   Tests                                    //
//----------------------------------------------------------------------------//

/// Run tests with:
/// cargo test -- --show-output tests_filtros
#[cfg(test)]
mod tests_filtros {
    use super::*;

    /// Avalia `expr` sobre `df` e devolve o resultado booleano linha a linha.
    fn avaliar(df: DataFrame, expr: Expr) -> PolarsResult<Vec<Option<bool>>> {
        let resultado = df.lazy().select([expr.alias("resultado")]).collect()?;
        Ok(resultado.column("resultado")?.bool()?.iter().collect())
    }

    #[test]
    /// Regressão (Situações 06a/06b): CST 49 e saídas NÃO são operações de crédito.
    fn operacoes_de_credito_exclui_cst_49_saidas_e_cst_fora_do_intervalo() -> PolarsResult<()> {
        let tipo_operacao = coluna(Left, "tipo_operacao");
        let cst = coluna(Left, "cst");
        let natureza = coluna(Left, "natureza");

        let df = df![
            tipo_operacao => [2, 1, 1, 1, 1, 1, 3, 1],
            cst           => [49, 49, 50, 53, 66, 67, 50, 50],
            natureza      => [None, Some(1), Some(1), Some(1), Some(12), Some(1), Some(1), None],
        ]?;

        let resultado = avaliar(df, operacoes_de_credito()?)?;

        assert_eq!(
            resultado,
            vec![
                Some(false), // saída, CST 49 (caso reportado de glosa indevida)
                Some(false), // entrada, CST 49
                Some(true),  // entrada, CST 50
                Some(true),  // entrada, CST 53
                Some(true),  // entrada, CST 66, natureza 12
                Some(false), // CST 67
                Some(false), // ajuste (tipo 3)
                Some(false), // natureza nula
            ]
        );

        Ok(())
    }

    #[test]
    fn csts_de_receita_bruta_e_de_credito_sao_disjuntos_para_cst_49() -> PolarsResult<()> {
        let cst = coluna(Left, "cst");
        let df = df![cst => [49, 1, 50, 56, 57, 60, 66, 67]]?;

        assert_eq!(
            avaliar(df.clone(), cst_de_receita_bruta()?)?,
            vec![
                Some(true),
                Some(true),
                Some(false),
                Some(false),
                Some(false),
                Some(false),
                Some(false),
                Some(false)
            ]
        );
        assert_eq!(
            avaliar(df.clone(), cst_50_a_66()?)?,
            vec![
                Some(false),
                Some(false),
                Some(true),
                Some(true),
                Some(false),
                Some(true),
                Some(true),
                Some(false)
            ]
        );
        assert_eq!(
            avaliar(df, cst_50_a_56()?)?,
            vec![
                Some(false),
                Some(false),
                Some(true),
                Some(true),
                Some(false),
                Some(false),
                Some(false),
                Some(false)
            ]
        );

        Ok(())
    }

    #[test]
    fn operacoes_de_entrada_ou_saida_ignora_nulos_e_ajustes() -> PolarsResult<()> {
        let tipo_operacao = coluna(Left, "tipo_operacao");
        let df = df![tipo_operacao => [Some(1), Some(2), Some(3), None]]?;

        assert_eq!(
            avaliar(df, operacoes_de_entrada_ou_saida()?)?,
            vec![Some(true), Some(true), Some(false), Some(false)]
        );

        Ok(())
    }

    #[test]
    fn aliquotas_de_receita_financeira_e_cumulativa() -> PolarsResult<()> {
        let aliq_pis = coluna(Left, "aliq_pis");
        let aliq_cof = coluna(Left, "aliq_cof");

        let df = df![
            aliq_pis => [Some(0.65), Some(0.65), Some(1.65), None],
            aliq_cof => [Some(4.0), Some(3.0), Some(7.6), Some(4.0)],
        ]?;

        assert_eq!(
            avaliar(df.clone(), aliquota_de_receita_financeira())?,
            vec![Some(true), Some(false), Some(false), Some(false)]
        );
        assert_eq!(
            avaliar(df, aliquota_de_receita_cumulativa())?,
            vec![Some(false), Some(true), Some(false), Some(false)]
        );

        Ok(())
    }
}

/// Run tests with:
/// cargo test -- --show-output tests_aliquotas_lc_224
#[cfg(test)]
mod tests_aliquotas_lc_224 {
    use super::*;

    #[test]
    fn aliquotas_reduzidas_a_10_por_cento_da_alíquota_padrao() -> PolarsResult<()> {
        let df = df![
            "pis" => [Some(0.165), Some(0.065), Some(0.0), Some(1.65), Some(0.165), None],
            "cof" => [Some(0.76), Some(0.30), Some(0.0), Some(7.6), Some(7.6), Some(0.76)],
        ]?;

        let resultado = df
            .lazy()
            .select([aliquotas_reduzidas_lc_224("pis", "cof").alias("r")])
            .collect()?;
        let valores: Vec<Option<bool>> = resultado.column("r")?.bool()?.iter().collect();

        assert_eq!(
            valores,
            vec![
                Some(true),  // não cumulativo reduzido
                Some(true),  // cumulativo reduzido
                Some(false), // alíquota zero
                Some(false), // alíquota padrão
                Some(false), // PIS reduzido, COFINS padrão
                Some(false), // PIS ausente
            ]
        );

        Ok(())
    }
}
