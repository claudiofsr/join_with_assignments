//! # Orquestrador de Regimes Fiscais (PIS/COFINS)
//!
//! Este módulo gerencia a aplicação de regras de enquadramento legal com base no código NCM
//! (Nomenclatura Comum do Mercosul) e na descrição dos itens da EFD Contribuições e documentos fiscais (NF-e/CT-e).
//!
//! A análise divide-se em três grandes pilares amparados pela legislação tributária federal:
//! 1. **Alíquota Zero**: Desonerações na venda no mercado interno (ex: Lei nº 10.925/2004 e Lei nº 10.865/2004).
//! 2. **Crédito Presumido**: Benefícios de compensação para a cadeia do agronegócio (ex: Decreto nº 8.533/2015).
//! 3. **Incidência Monofásica**: Concentração do tributo no produtor/importador, com desoneração nas etapas seguintes (ex: Lei nº 10.147/2000).

use polars::prelude::*;

use crate::{
    JoinResult, LazyFrameExtension,
    Side::{Left, Right},
    coluna, get_output_same_type, operacoes_de_entrada_ou_saida,
    regime_fiscal::{
        legislacao_aliquota_zero::base_legal_de_aliquota_zero,
        legislacao_credito_presumido::base_legal_de_credito_presumido,
        legislacao_incidencia_monofasica::base_legal_de_incidencia_monofasica,
    },
};

/// Representa os regimes fiscais gerenciados pelo sistema analítico.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RegimesFiscais {
    /// Regime de Alíquota Zero (vendas desoneradas no mercado interno).
    AliquotaZero,
    /// Regime de Crédito Presumido (compensação de custos de etapas anteriores).
    CreditoPresumido,
    /// Regime de Incidência Monofásica (concentração tributária na produção/importação).
    IncidenciaMonofasica,
}

impl RegimesFiscais {
    /// Retorna o nome da coluna final de saída que será inserida no DataFrame.
    pub const fn get_column_name(&self) -> &'static str {
        match self {
            Self::AliquotaZero => "Alíquota Zero",
            Self::CreditoPresumido => "Crédito Presumido",
            Self::IncidenciaMonofasica => "Incidência Monofásica",
        }
    }

    /// Associa o regime fiscal à sua respectiva função de validação de base legal.
    ///
    /// Cada função avalia o enquadramento com base na tupla `(NCM, Descrição)`.
    pub fn get_base_legal_fn(
        &self,
    ) -> impl Fn(u64, &str) -> Option<&'static str> + Send + Sync + 'static {
        match self {
            Self::AliquotaZero => base_legal_de_aliquota_zero,
            Self::CreditoPresumido => base_legal_de_credito_presumido,
            Self::IncidenciaMonofasica => base_legal_de_incidencia_monofasica,
        }
    }

    /// Cria uma expressão Polars encapsulada para mapear e aplicar as validações do regime fiscal de forma segura.
    ///
    /// Reduz a duplicação de lógica (DRY) ao criar uma estrutura de dados `Struct` contendo
    /// a coluna de NCM convertida em String e a descrição física do item.
    pub fn make_eval_expr(&self, ncm_col: &str, desc_col: &str, alias: &'static str) -> Expr {
        let regime = *self;
        as_struct(vec![col(ncm_col).cast(DataType::String), col(desc_col)])
            .map(
                move |col: Column| aplicar_regime_fiscal(&col, regime),
                get_output_same_type,
            )
            .alias(alias)
    }
}

/// Adiciona a coluna analítica de "Alíquota Zero" ao `LazyFrame`.
///
/// Preenche a base legal correspondente de acordo com as regras estabelecidas na
/// Lei nº 10.925/2004 (Cesta Básica e insumos agrícolas) e Lei nº 10.865/2004.
pub fn adicionar_coluna_de_aliquota_zero(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    adicionar_coluna_de_regime_fiscal(lazyframe, RegimesFiscais::AliquotaZero)
}

/// Adiciona a coluna analítica de "Crédito Presumido" ao `LazyFrame`.
///
/// Preenche os enquadramentos de crédito presumido de insumos do agronegócio,
/// sob as regras da Lei nº 12.058/2009 (bovinos) ou Decreto nº 8.533/2015 (leite).
pub fn adicionar_coluna_de_credito_presumido(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    adicionar_coluna_de_regime_fiscal(lazyframe, RegimesFiscais::CreditoPresumido)
}

/// Adiciona a coluna analítica de "Incidência Monofásica" ao `LazyFrame`.
///
/// Identifica bens sujeitos ao regime monofásico de PIS/COFINS nas cadeias de combustíveis,
/// fármacos, cosméticos, autopeças e bebidas frias (Leis nº 9.718/98, 10.147/00 e 13.097/15).
pub fn adicionar_coluna_de_incidencia_monofasica(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    adicionar_coluna_de_regime_fiscal(lazyframe, RegimesFiscais::IncidenciaMonofasica)
}

/**
Esta função adiciona uma nova coluna ao LazyFrame com informações sobre a
incidência das Contribuições de acordo com o regime fiscal específico.

As informações adicionadas na nova coluna sobre a incidência das Contribuições
são obtidas conforme código NCM e descrição dos itens.

Ou seja, a legislação adicionada é resultado da função: fn(NCM, Descrição dos Itens).

 * `lazyframe`: LazyFrame de entrada.
 * `regime_fiscal`: regime analisado (ex.: AliquotaZero).
*/
fn adicionar_coluna_de_regime_fiscal(
    lazyframe: LazyFrame,
    regime_fiscal: RegimesFiscais,
) -> JoinResult<LazyFrame> {
    let output_col_name = regime_fiscal.get_column_name();

    let ncm_col_a: &str = coluna(Left, "ncm"); // "Código NCM";
    let desc_col_a: &str = coluna(Left, "item_desc"); // "Descrição do Item";
    let temp_col_a: &str = "Coluna Temporária A";

    let ncm_col_b: &str = coluna(Right, "ncm"); // "Código NCM : NF Item (Todos)";
    let desc_col_b: &str = coluna(Right, "descricao_mercadoria"); // "Descrição da Mercadoria/Serviço : NF Item (Todos)";
    let temp_col_b: &str = "Coluna Temporária B";

    // Combina a verificação de nulos com a condição de entrada ou saída.
    // Unifica o filtro de validação para as colunas temporárias geradas
    let boolean_a: Expr = operacoes_de_entrada_ou_saida()?.and(col(temp_col_a).is_not_null());
    let boolean_b: Expr = operacoes_de_entrada_ou_saida()?.and(col(temp_col_b).is_not_null());

    // Exemplo: 'NCM 2207.10.90 : Alíquota Zero - Lei xxx.'
    let exp_a: Expr = concat_str(
        [lit("NCM"), col(ncm_col_a), lit(":"), col(temp_col_a)],
        " ",
        true,
    );
    let exp_b: Expr = concat_str(
        [lit("NCM"), col(ncm_col_b), lit(":"), col(temp_col_b)],
        " ",
        true,
    );

    let lazyframe = lazyframe
        // Adicionar 2 colunas temporárias
        .with_columns([
            regime_fiscal.make_eval_expr(ncm_col_a, desc_col_a, temp_col_a),
            regime_fiscal.make_eval_expr(ncm_col_b, desc_col_b, temp_col_b),
        ])
        .with_column(
            // Adicionar 1 coluna que concentra as informações das 2 colunas temporárias
            when(boolean_a)
                .then(exp_a)
                .when(boolean_b)
                .then(exp_b)
                .otherwise(lit(NULL))
                .alias(output_col_name),
        )
        // Remover 2 colunas temporárias
        .drop_columns(&[temp_col_a, temp_col_b])?;

    Ok(lazyframe)
}

/// Avalia uma coluna estruturada do Polars composta por NCM e descrição física.
///
/// Trata os tipos internos da coluna `StructColumn` de forma segura, prevenindo
/// erros de indexação ou falhas em linhas com esquemas ou valores ausentes.
fn aplicar_regime_fiscal(col: &Column, regime_fiscal: RegimesFiscais) -> PolarsResult<Column> {
    // Converte a coluna em StructChunked para acessar os campos
    // (exige a feature "dtype-struct" no Cargo.toml).
    let struct_chunked: &StructChunked = col.struct_()?;
    let fields = struct_chunked.fields_as_series();

    if fields.len() < 2 {
        return Err(PolarsError::ComputeError(
            "Coluna do tipo Struct necessita de ao menos 2 campos (NCM e Descrição)".into(),
        ));
    }

    // Get the fields as Series. Expected order: NCM (index 0), Description (index 1).
    let ser_codigoncm: &Series = &fields[0];
    let ser_descricao: &Series = &fields[1];

    // ChunkedArray<StringType> do NCM e da descrição, para iterar com eficiência.
    let ca_str_ncm = ser_codigoncm.str()?;
    let ca_str_dsc = ser_descricao.str()?;

    // Obtém a função de base legal do regime.
    let base_legal = regime_fiscal.get_base_legal_fn(); // obtém a função específica

    // Percorre NCM e descrição aplicando a função base_legal.
    let new_col: Column = ca_str_ncm
        .iter()
        .zip(ca_str_dsc.iter())
        .map(|(opt_ncm, opt_desc)| match (opt_ncm, opt_desc) {
            (Some(ncm_str), Some(desc_str)) => match parse_ncm_to_u64(ncm_str) {
                Some(ncm) => base_legal(ncm, desc_str),
                None => {
                    eprintln!("Warning: Failed to extract digits from NCM '{}'", ncm_str);
                    None
                }
            },
            _ => None, // sem NCM ou descrição, devolve None
        })
        .collect::<StringChunked>()
        .into_column();

    Ok(new_col)
}

/// Extrai os dígitos de uma string e os converte para `u64`.
///
/// Remove pontuações comuns (ex: "2207.10.90" torna-se `22071090`) de forma otimizada
/// em nível de bytes ASCII.
///
/// ### Funcionamento:
/// 1. **`bytes()`**: Processa a string como bytes brutos (`u8`), evitando a decodificação UTF-8.
/// 2. **`filter()`**: Retém apenas os bytes no intervalo de `'0'` a `'9'` (ASCII 48 a 57).
/// 3. **`map()`**: Converte o byte em seu valor numérico real de 0 a 9 subtraindo `b'0'`.
/// 4. **`fold()`**: Acumula os dígitos deslocando as casas decimais à esquerda (`* 10`).
///    Inicia com `None` para retornar `None` se nenhum dígito for encontrado.
pub fn parse_ncm_to_u64(ncm_str: &str) -> Option<u64> {
    ncm_str
        .bytes()
        .filter(|b| b.is_ascii_digit())
        .map(|b| (b - b'0') as u64)
        .fold(None, |acc, digito| {
            // Inicializa com o primeiro dígito ou
            // desloca o valor existente multiplicando por 10 e soma o novo dígito
            Some(acc.map_or(digito, |valor| valor * 10 + digito))
        })
}

/// Execute os testes com:
///
/// `cargo test -- --show-output tests_extracao_ncm`
#[cfg(test)]
#[path = "../tests/regime_fiscal/extracao_ncm.rs"]
mod tests_extracao_ncm;

// ----------------------------------------------------------------------------
// TESTS
// ----------------------------------------------------------------------------

/// Execute os testes com:
///
/// `cargo test -- --show-output regime_fiscal_tests`
#[cfg(test)]
#[path = "../tests/regime_fiscal/aplicacao_do_regime.rs"]
mod regime_fiscal_tests;
