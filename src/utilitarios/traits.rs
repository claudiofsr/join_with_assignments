use std::collections::HashSet;

use polars::prelude::*;

use crate::{
    MyColumn,
    Side::{Left, Middle, Right},
    coluna, get_cnpj_base_expr,
};

/// Extensão de [`ListNameSpace`] para remover duplicados elemento a elemento.
pub trait ListNameSpaceExt {
    /// Aplica a operação de unicidade em cada linha, dentro da lista.
    ///
    /// Remove os valores repetidos de cada sublista, preservando a primeira
    /// ocorrência. Usa internamente `.eval(element().unique())`
    /// no motor de avaliação lazy.
    ///
    /// # Exemplos
    ///
    /// ```rust
    /// use polars::prelude::*;
    /// // Importa a trait para disponibilizar `.unique()`
    /// use join_with_assignments::ListNameSpaceExt;
    ///
    /// # fn main() -> PolarsResult<()> {
    /// // DataFrame de entrada com sublistas de tamanhos diferentes
    /// let lf = df![
    ///     "keys" => [
    ///         Some(Series::from_iter([1, 2, 2, 2, 3])),
    ///         Some(Series::from_iter([4, 5, 4]))
    ///     ]
    /// ]?
    /// .lazy();
    ///
    /// // Remove os duplicados em cada lista
    /// let df_unique = lf
    ///     .select([col("keys").list().unique()])
    ///     .collect()?;
    ///
    /// // DataFrame esperado
    /// let expected = df![
    ///     "keys" => [
    ///         Some(Series::from_iter([1, 2, 3])),
    ///         Some(Series::from_iter([4, 5]))
    ///     ]
    /// ]?;
    ///
    /// // Confere o resultado
    /// assert_eq!(df_unique, expected);
    /// # Ok(())
    /// # }
    /// ```
    fn unique(self) -> Expr;
}

impl ListNameSpaceExt for ListNameSpace {
    #[inline]
    fn unique(self) -> Expr {
        self.eval(element().unique())
    }
}

pub trait ExprExtension {
    /// Arredonda para o número de casas informado (RoundMode::HalfAwayFromZero).
    fn round_expr(self, decimals: u32) -> Self;
}

impl ExprExtension for Expr {
    fn round_expr(self, decimals: u32) -> Self {
        self.round(decimals, RoundMode::HalfAwayFromZero)
    }
}

/// Extensão de `LazyFrame` com funcionalidades adicionais.
pub trait LazyFrameExtension {
    /// Formata os textos de colunas específicas de um LazyFrame:
    ///
    /// - substitui espaços repetidos por um só;
    /// - remove espaços e '&' das extremidades.
    fn format_values(self) -> Self;

    /// Arredonda as colunas decimais (Float32 e Float64) para o número de casas
    /// informado, com expressões do Polars.
    ///
    /// As colunas de outros tipos não mudam.
    fn round_float_columns(self, decimals: u32) -> Self;

    /// Adicionar colunas auxiliares das situações de glosa.
    ///
    /// Adicionar 3 colunas contendo CNPJ Base
    fn adicionar_colunas_auxiliares(self) -> Self;

    /// Remove colunas de um `LazyFrame`.
    ///
    /// Recebe os nomes das colunas e tenta removê-las.
    /// Primeiro verifica quais existem no schema do `LazyFrame`:
    /// as existentes são removidas; as inexistentes geram um aviso.
    ///
    /// ### Argumentos
    ///
    /// * `self` - o `LazyFrame`.
    /// * `columns_to_drop` - nomes das colunas
    ///   a remover.
    ///
    /// ### Retorno
    ///
    /// `PolarsResult` com o `LazyFrame` sem as colunas informadas,
    /// ou erro se o schema não puder ser obtido.
    ///
    /// ### Exemplos
    ///
    /// ```rust
    /// use polars::prelude::*;
    /// use crate::join_with_assignments::LazyFrameExtension;
    ///
    /// fn main() -> PolarsResult<()> {
    ///     let df = df! {
    ///         "col1" => &[1, 2, 3],
    ///         "col2" => &["a", "b", "c"],
    ///         "col3" => &[true, false, true],
    ///         "col4" => &[10.0, 20.0, 30.0],
    ///     }?;
    ///
    ///     let lf = df.lazy();
    /// // Tenta remover colunas existentes e inexistentes
    ///     let dropped_lf = lf.drop_columns(&["col2", "col_nonexistent", "col4"])?;
    ///
    ///     let collected_df = dropped_lf.collect()?;
    ///     println!("{:?}", collected_df);
    ///
    /// // O resultado não terá "col2" nem "col4";
    /// // "col_nonexistent" é ignorada, com aviso no stderr.
    /// // Restam apenas "col1" e "col3".
    ///
    ///     let col_names: Vec<&str> = collected_df
    ///         .get_column_names()
    ///         .into_iter()
    ///         .map(|c| c.as_str())
    ///         .collect();
    ///
    ///     assert!(col_names.contains(&"col1"));
    ///     assert!(col_names.contains(&"col3"));
    ///
    ///     assert!(!col_names.contains(&"col2"));
    ///     assert!(!col_names.contains(&"col4"));
    ///
    /// // Número final de colunas
    /// assert_eq!(collected_df.width(), 2); // 4 iniciais - 2 removidas = 2
    ///     Ok(())
    /// }
    /// ```
    fn drop_columns(self, columns_to_drop: &[&str]) -> PolarsResult<Self>
    where
        Self: std::marker::Sized;
}

impl LazyFrameExtension for LazyFrame {
    fn format_values(self) -> Self {
        // Nomes das colunas
        let glosar: &str = coluna(Middle, "glosar");
        let valor_bc: &str = coluna(Left, "valor_bc");

        self.with_columns([
            col(valor_bc).round_expr(2),
            col(glosar)
                // Substituir multiple_whitespaces " " por apenas um " "
                .str()
                .replace_all(lit(r"\s{2,}"), lit(" "), false)
                // Remover multiple_whitespaces " " e/or "&" das extremidades da linha
                .str()
                .replace_all(lit(r"^[\s&]+|[\s&]+$"), lit(""), false),
        ])
    }

    fn round_float_columns(self, decimals: u32) -> Self {
        // Seleciona as colunas Float32 ou Float64.
        let float_cols_selector = dtype_cols(&[DataType::Float32, DataType::Float64])
            .as_selector()
            .as_expr();

        self.with_columns([
            // Arredonda diretamente as colunas decimais selecionadas.
            float_cols_selector.round_expr(decimals).name().keep(), // mantém o nome original
        ])
    }

    fn adicionar_colunas_auxiliares(self) -> Self {
        let columns: Vec<&str> = vec![
            coluna(Left, "contribuinte_cnpj"), // "CNPJ dos Estabelecimentos do Contribuinte"
            "CNPJ Base do Contribuinte",       // coluna auxiliar
            coluna(Right, "remetente_cnpj2"), // "CTe - Remetente das mercadorias transportadas: CNPJ/CPF de Conhecimento : ConhecimentoInformacaoNFe"
            "CNPJ Base do Remetente",         // coluna auxiliar
            coluna(Right, "destinatario_cnpj"), // "CTe - Informações do Destinatário do CT-e: CNPJ/CPF de Conhecimento : ConhecimentoValoresPrestacaoServico-Componentes"
            "CNPJ Base do Destinatário",        // coluna auxiliar
            coluna(Right, "chave_de_acesso"), // "Inf. NFe - Chave de acesso da NF-e : ConhecimentoInformacaoNFe"
            "Valor Total de Documentos Vinculados", // coluna auxiliar
        ];

        // CTe: 123, 2 NFes: [123, 123] de valor total = 345.85
        // NFe: 123, 2 CTes: [123, 123] de valor total = 217.01
        // https://docs.pola.rs/user-guide/expressions/strings/#extract-a-pattern
        let pattern: Expr = lit(r"(?i)valor total = (.*)"); // expressão regular

        self.with_columns([
            // Acrescenta 3 colunas com o CNPJ Base.
            get_cnpj_base_expr(columns[0]).alias(columns[1]),
            get_cnpj_base_expr(columns[2]).alias(columns[3]),
            get_cnpj_base_expr(columns[4]).alias(columns[5]),
            col(columns[6])
                .str()
                .extract(pattern, 1)
                .cast(DataType::Float64)
                .alias(columns[7]), // coluna auxiliar
        ])
    }

    fn drop_columns(self, columns_to_drop: &[&str]) -> PolarsResult<Self>
    where
        Self: std::marker::Sized,
    {
        // Obtém o schema do LazyFrame;
        // em caso de falha, devolve o erro.
        let schema = self.clone().collect_schema()?;

        // Divide `columns_to_drop` em dois grupos:
        // 1. `existing_columns`: presentes no schema do LazyFrame;
        // 2. `non_existent_columns`: ausentes do schema.
        let (existing_columns_to_drop, non_existent_columns): (Vec<&str>, Vec<&str>) =
            columns_to_drop
                .iter()
                .partition(|&col_name| schema.contains(col_name));

        // Avisa sobre as colunas inexistentes, que não podem ser removidas.
        if !non_existent_columns.is_empty() {
            eprintln!(
                "Warning: The following columns were not found and could not be dropped: {:#?}",
                non_existent_columns
            );
        }

        if existing_columns_to_drop.is_empty() {
            // Sem colunas a remover, devolve o LazyFrame original,
            // evitando um `drop` de lista vazia.
            Ok(self)
        } else {
            // Remove somente as colunas existentes.
            // `by_name` com `true`: a lista contém nomes de colunas.
            Ok(self.drop(by_name(existing_columns_to_drop, true, true)))
        }
    }
}

/// Converte uma Series do Polars em uma expressão literal do tipo lista.
///
/// Útil em `Expr::is_in`, para verificar se os valores de uma coluna pertencem
/// a um conjunto fixo. A expressão resultante é uma Series literal de uma única
/// linha, cuja lista contém todos os elementos da Series original.
///
/// Internamente, a Series é implodida em uma List Series de uma linha e
/// convertida em expressão literal: é a forma idiomática de representar uma
/// lista fixa de valores para testes de pertinência.
///
/// Ver o parâmetro 'nulls_equal' de is_in:
/// <https://github.com/pola-rs/polars/pull/21426>
///
pub trait ToLiteralListExpr {
    /// Converte a Series em uma expressão literal
    /// do tipo lista.
    fn to_list_expr(&self) -> PolarsResult<Expr>;
}

// Implementação para Series.

impl ToLiteralListExpr for Series {
    fn to_list_expr(&self) -> PolarsResult<Expr> {
        Ok(self.implode()?.into_series().lit())
    }
}

/**
`FloatIterExt` acrescenta a iteradores de `f64`
a busca dos valores mínimo e máximo.

A comparação usa `f64::max` e `f64::min`.

**Tratamento de `NaN`:**
- se um argumento for `NaN`, `f64::max` e `f64::min` devolvem o outro
  (ex.: `f64::max(1.0, f64::NAN)` é `1.0`);
- se ambos forem `NaN`, o resultado é `NaN`;
- com o iterador vazio, o resultado é `f64::NAN` (acumulador inicial do `fold`).

Exemplo:
```
use join_with_assignments::FloatIterExtension;

let vector = vec![4.2, -3.7, 8.1, 0.9, -2.8, 0.0, -0.0];
let max = vector
    .iter()
    .cloned() // // necessário, pois `vector.iter()` produz `&f64`
    .float_max();
assert_eq!(max, 8.1);

let min = vector
    .iter()
    .cloned()
    .float_min();
assert_eq!(min, -3.7);

let empty_vector: Vec<f64> = vec![];
let max_empty = empty_vector.iter().cloned().float_max();
assert!(max_empty.is_nan()); // // iterador vazio resulta em NaN

let nan_vector: Vec<f64> = vec![1.0, f64::NAN, 3.0];
let max_with_nan = nan_vector.iter().cloned().float_max();
assert_eq!(max_with_nan, 3.0); // // NaN é ignorado; o máximo é 3.0

let min_with_nan = nan_vector.iter().cloned().float_min();
assert_eq!(min_with_nan, 1.0); // // NaN é ignorado; o mínimo é 1.0

let all_nan_vector: Vec<f64> = vec![f64::NAN, f64::NAN];
let max_all_nan = all_nan_vector.iter().cloned().float_max();
assert!(max_all_nan.is_nan()); // // se todos forem NaN, o resultado é NaN
```
 */
pub trait FloatIterExtension {
    /// Maior valor `f64` do iterador.
    ///
    /// Com o iterador vazio, devolve `f64::NAN`.
    /// Elementos `NaN` são ignorados em favor dos demais.
    /// Se todos forem `NaN`, devolve `f64::NAN`.
    ///
    /// ### Retorno
    /// O maior valor, ou `f64::NAN` se vazio ou só houver `NaN`.
    fn float_max(&mut self) -> f64;

    /// Menor valor `f64` do iterador.
    ///
    /// Com o iterador vazio, devolve `f64::NAN`.
    /// Elementos `NaN` são ignorados em favor dos demais.
    /// Se todos forem `NaN`, devolve `f64::NAN`.
    ///
    /// ### Retorno
    /// O menor valor, ou `f64::NAN` se vazio ou só houver `NaN`.
    fn float_min(&mut self) -> f64;
}

impl<I> FloatIterExtension for I
where
    I: Iterator<Item = f64>,
{
    fn float_max(&mut self) -> f64 {
        // `f64::max`: se um argumento for NaN, devolve o outro;
        // se ambos forem NaN, devolve NaN.
        // O valor inicial f64::NAN faz o iterador vazio devolver NaN.
        self.fold(f64::NAN, f64::max)
    }

    fn float_min(&mut self) -> f64 {
        // `f64::min`: se um argumento for NaN, devolve o outro;
        // se ambos forem NaN, devolve NaN.
        // O valor inicial f64::NAN faz o iterador vazio devolver NaN.
        self.fold(f64::NAN, f64::min)
    }
}

/// Métodos adicionais para DataFrame.
pub trait DataFrameExtension {
    /// Reordena as colunas do DataFrame conforme a ordem canônica.
    ///
    /// Colunas fora da ordem canônica são omitidas; colunas da ordem canônica
    /// ausentes do DataFrame são ignoradas. A ordem canônica vem de
    /// `MyColumn::get_columns()`.
    ///
    /// Usa `DataFrame::select` para reordenar.
    fn sort_by_columns(&self, opt_msg: Option<&str>) -> PolarsResult<Self>
    where
        Self: std::marker::Sized;
}

impl DataFrameExtension for DataFrame {
    /// Reordena as colunas conforme `MyColumn::get_columns()`.
    fn sort_by_columns(&self, opt_msg: Option<&str>) -> PolarsResult<Self> {
        // Nomes das colunas presentes no DataFrame, para consulta rápida.
        let current_columns: HashSet<PlSmallStr> =
            self.get_column_names_owned().into_iter().collect();

        if let Some(msg) = opt_msg {
            println!("{msg}")
        }

        // Filtra a lista canônica, mantendo apenas as colunas presentes,
        // e extrai os nomes na ordem desejada.
        let columns_to_select: Vec<&str> = MyColumn::get_columns()
            .iter()
            // Somente colunas da lista canônica que existem no DataFrame.
            .filter(|col| current_columns.contains(col.name))
            .enumerate()
            .map(|(index, col)| {
                // Exibe os nomes das colunas e os respectivos tipos.
                if opt_msg.is_some() {
                    println!(
                        "column {:02}: (\"{}\", DataType::{}),",
                        index + 1,
                        col.name,
                        col.dtype
                    );
                }
                col.name
            })
            .collect();

        // Seleciona as colunas existentes, na ordem definida.
        self.select(columns_to_select)
    }
}

/// Execute os testes com:
/// cargo test -- --show-output tests_list_unique
#[cfg(test)]
#[path = "../tests/utilitarios/list_unique.rs"]
mod tests_list_unique;

/// Execute os testes com:
/// cargo test -- --show-output tests_drop_columns
#[cfg(test)]
#[path = "../tests/utilitarios/drop_columns.rs"]
mod tests_drop_columns;

/// Execute os testes com:
/// cargo test -- --show-output tests_to_list_expr
#[cfg(test)]
#[path = "../tests/utilitarios/to_list_expr.rs"]
mod tests_to_list_expr;

#[cfg(test)]
/// `cargo test -- --show-output min_max_f64_tests`
#[path = "../tests/utilitarios/min_max_f64.rs"]
mod min_max_f64_tests;
