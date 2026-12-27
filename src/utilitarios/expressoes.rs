use polars::prelude::*;

/**
Extrai e formata a base de 8 caracteres de um CNPJ (Cadastro Nacional da
Pessoa Jurídica) presente em uma coluna de texto.

A máscara é AA.AAA.AAA/AAAA-DV, em que "A" é letra ou número. A função extrai
os 8 primeiros caracteres alfanuméricos (AA.AAA.AAA)
e os formata com pontos.

### Exemplo de uso:
```
use polars::prelude::*;
use join_with_assignments::get_cnpj_base_expr;

fn main() -> PolarsResult<()> {

    let df: DataFrame = df!(
        "text_col"  => &[
            Some("Empresa ABC 129.456.789/0001-90 LTDA com filial 12.345.678/0001-90 LTDA"),
            Some("CNPJ: 12456ABC000123"),
            Some("Multiple bases: 11.222.333/0001-00 and 44.555.666/0001-00"),
            Some("Invalid CNPJ base 12345"),
            None,
        ],
    )?;

    let result_df = df
        .lazy()
        .with_column(get_cnpj_base_expr("text_col"))
        .collect()?;

    let expected_df = df!(
        "cnpj_col" => &[
            Some("12.345.678"),
            Some("12.456.ABC"),
            Some("11.222.333"),
            None,
            None,
        ]
    )?;

    assert_eq!(result_df, expected_df);
    Ok(())
}
```
*/
pub fn get_cnpj_base_expr(column_name: &str) -> Expr {
    // Expressão regular que identifica um CNPJ completo e captura a base de 8 caracteres.
    let cnpj_extract_pattern: Expr = lit(r"(?x)
        (?:\A|\b)         # Non-capturing: the start of the string or a word boundary
        (                 # Start Capture Group (the CNPJ base) (e.g., 12.CDE.678)
            [\dA-Z]{2}    # Matches exactly 2 alphanumeric characters (first part)
            \.?           # Optional dot
            [\dA-Z]{3}    # Matches exactly 3 alphanumeric characters (second part)
            \.?           # Optional dot
            [\dA-Z]{3}    # Matches exactly 3 alphanumeric characters (third part)
        )
        (?:               # Non-capturing group for the suffix
            \/?           # Optional slash
            [\dA-Z]{4}    # Matches exactly 4 alphanumeric characters (branch/filial code)
            -?            # Optional hyphen
            \d{2}         # Matches exactly 2 digits (checksum).
        )
        (?:\z|\b)         # Non-capturing: the end of the string or a word boundary
    ");

    // Expressão regular que formata a base extraída:
    // "12CDE678" ou "12.CDE.678" resultam em "12.CDE.678".
    let cnpj_format_pattern: Expr = lit(r"(?x)
        ^
        ([\dA-Z]{2})  # Capture Group 1: Matches and captures the first 2 alphanumeric characters.
        \.?           # Matches an optional literal dot.
        ([\dA-Z]{3})  # Capture Group 2: Matches and captures the next 3 alphanumeric characters.
        \.?           # Matches an optional literal dot.
        ([\dA-Z]{3})  # Capture Group 3: Matches and captures the last 3 alphanumeric characters.
        $
    ");

    col(column_name)
        .cast(DataType::String) // converte a coluna de entrada para String
        .str()
        .extract(cnpj_extract_pattern, 1) // captura o primeiro grupo (a base do CNPJ)
        .str()
        // Captura as três partes da base de 8 caracteres
        // e substitui o texto pela versão formatada.
        .replace(cnpj_format_pattern, lit("$1.$2.$3"), false) // `false`: o padrão é uma expressão regular
        .alias(column_name) // mantém o nome original da coluna
}

/**
Formata um código NCM (Nomenclatura Comum do Mercosul) de uma coluna de texto.

Extrai o primeiro possível NCM do texto, limpa, completa com zero à esquerda
se tiver 7 dígitos e formata no padrão "XXXX.XX.XX".
Se não houver sequência compatível com NCM (7 ou 8 dígitos),
o texto original é preservado.

Exemplos:
- "12345678"     -> "1234.56.78"
- "1234-56.78"   -> "1234.56.78"
- "1234567"      -> "0123.45.67" (completado com zero à esquerda)
- "NCM: 12345678" -> "1234.56.78"
- "Invalid NCM 12345" -> "Invalid NCM 12345" (texto original, não é NCM)
- "Multiple: 1234.5678 and 90.12.3456" -> "1234.56.78" (só o primeiro é extraído)

### Argumentos:
- `column_name`: nome da coluna de texto.

### Retorno:
Uma `Expr` que extrai e formata o código NCM.

### Exemplo de uso:
```
use polars::prelude::*;
use join_with_assignments::formatar_ncm_expr;

fn main() -> PolarsResult<()> {

    let df: DataFrame = df!(
        "text_col"  => &[
            Some("12345678"),
            Some("1234-56.78"),
            Some("NCM 1234567"), // NCM com 7 dígitos
            Some("Invalid NCM 12345"),
            Some("Multiple: 1234.5678 and 90.12.3456"),
            None,
            Some("abc"),
        ],
    )?;

    let result_df = df
        .lazy()
        .with_column(formatar_ncm_expr("text_col"))
        .collect()?;

    let expected_df = df!(
        "cnpj_col" => &[
            Some("1234.56.78"),
            Some("1234.56.78"),
            Some("0123.45.67"), // NCM de 7 dígitos completado
            Some("Invalid NCM 12345"),
            Some("1234.56.78"),
            None,
            Some("abc"),
        ]
    )?;

    assert_eq!(result_df, expected_df);
    Ok(())
}
```
*/
pub fn formatar_ncm_expr(column_name: &str) -> Expr {
    // Converte a coluna para String (aceita também tipos como i64).
    let string_col = col(column_name).cast(DataType::String);

    // Expressão regular que captura a primeira sequência compatível com NCM.
    // Ela exige:
    // - fronteira sem dígito `(?:\A|\D)`, para iniciar um novo NCM.
    let ncm_extraction_regex = lit(r"(?x)
        (?:\A|\D) # Non-capturing: beginning of text or not digit; Ensures the match is not preceded by a digit.
        (              # Start Capture Group
            [\d]{3,4}  # Matches exactly 3 or 4 digits (first part)
            [\.\-]?    # Optional dot or hyphen
            [\d]{2}    # Matches exactly 2 digits (second part)
            [\.\-]?    # Optional dot or hyphen
            [\d]{2}    # Matches exactly 2 digits (third part)
        )
        (?:\z|\D) # Non-capturing: end of text or not digit; Ensures the match is not followed by a digit.
    ");

    // Expressão regular que identifica todos os caracteres que não são dígitos:
    // "1234.56.78" ou "abc12345678def" resultam em "12345678".
    let non_digit_pattern = lit(r"\D");

    // Passo 1: extrai a primeira ocorrência e remove o que não for dígito.
    let cleaned_digits = string_col
        .clone()
        .str()
        .extract(ncm_extraction_regex, 1)
        .str()
        .replace_all(non_digit_pattern, lit(""), false) // `false`: o padrão é uma expressão regular
        .alias("cleaned_digits_temp");

    // Sequência compatível com NCM: 7 ou 8 dígitos.
    let is_ncm_like_pattern = lit(r"^\d{7,8}$");

    // Verifica se há apenas dígitos, com tamanho compatível com NCM.
    let is_ncm_like = cleaned_digits
        .clone()
        .str()
        .contains(is_ncm_like_pattern, false);

    // Passo 2: aplica zfill(8) condicionalmente,
    // somente se o texto limpo tiver 7 ou 8 dígitos;
    // senão, mantém o valor original (anterior à limpeza).
    // O zero à esquerda completa 8 dígitos,
    // por meio de `when().then().otherwise()`.
    let zfilled_ncm = when(is_ncm_like)
        .then(cleaned_digits.clone().str().zfill(lit(8)))
        .otherwise(string_col) // se não for NCM, volta ao texto original
        .alias("zfilled_ncm_temp");

    // Padrão do formato final "XXXX.XX.XX",
    // aplicável a exatamente 8 dígitos.
    let ncm_format_pattern = lit(r"^(\d{4})(\d{2})(\d{2})$");

    // Passo 3: aplica a formatação final.
    // `replace` transforma "12345678" em "1234.56.78".
    // Se `zfilled_ncm` (NCM completado ou texto original) não casar com
    // `ncm_format_pattern`, `replace` o devolve sem alteração.
    // Isso cobre os casos em que se voltou a `string_col` no passo anterior
    // e textos como "abc".
    zfilled_ncm
        .str()
        .replace(ncm_format_pattern, lit("$1.$2.$3"), false) // `false`: o padrão é uma expressão regular
        .alias(column_name) // devolve o nome original da coluna
}

/// Formata uma coluna `List<Date>` como texto: `[DD/MM/AAAA, DD/MM/AAAA]`.
///
/// Em cada linha, converte as datas da lista para "DD/MM/AAAA", une com ", "
/// e envolve o resultado em colchetes.
///
/// Lista nula gera resultado nulo,
/// pela propagação de nulos do Polars nas operações de texto.
///
/// # Argumentos
///
/// * `column_name` - nome da coluna `List<Date>`.
///
/// # Retorno
///
/// A `Expr` do Polars que transforma a coluna.
pub fn format_list_dates(column_name: &str) -> Expr {
    lit("[")
    + col(column_name)
        .list()
        .eval(element().dt().strftime("%d/%m/%Y")) // formata cada data
        .list()
        .join(lit(", "), true) // une as datas formatadas
    + lit("]")
}

pub fn add_leading_zeros(series: Series, fill: usize) -> PolarsResult<Option<Series>> {
    match series.dtype() {
        DataType::Int64 => leading_zeros(series, fill),
        _ => {
            eprintln!("fn add_leading_zeros()");
            eprintln!("Series: {series:?}");
            eprintln!("Leading Zeroes: {fill}");
            Err(PolarsError::InvalidOperation(
                format!(
                    "Not supported for Series with DataType {:?}",
                    series.dtype()
                )
                .into(),
            ))
        }
    }
}

fn leading_zeros(series: Series, fill: usize) -> PolarsResult<Option<Series>> {
    let new_series: Series = series
        .i64()?
        .iter()
        .map(|option_i64: Option<i64>| option_i64.map(|int64| format!("{int64:0fill$}")))
        .collect::<StringChunked>()
        .into_series();

    Ok(Some(new_series))
}

/// Normaliza a chave de acesso preservando o CNPJ alfanumérico (IN RFB nº 2.229/2024).
///
/// Remove apenas separadores (espaços, pontos, traços, barras, aspas e apóstrofos) e
/// converte para caixa alta, mantendo dígitos e letras `[0-9A-Z]`. Ao contrário de
/// remover todos os não dígitos, preserva as letras do CNPJ alfanumérico e evita que
/// lixo como "abc123" vire "123" e case falsamente com uma chave real.
pub fn normalizar_chave(column_name: &str) -> Expr {
    col(column_name)
        .str()
        .replace_all(lit(r#"[.\-/\s'"]"#), lit(""), false)
        .str()
        .to_uppercase()
        .alias(column_name)
}

#[cfg(test)]
#[path = "../tests/utilitarios/format_list_dates.rs"]
mod tests_format_list_dates;

#[cfg(test)]
#[path = "../tests/utilitarios/ncm.rs"]
mod ncm_tests;

#[cfg(test)]
#[path = "../tests/utilitarios/cnpj.rs"]
mod cnpj_tests;

#[cfg(test)]
#[path = "../tests/utilitarios/normalizar_chave.rs"]
mod tests_normalizar_chave;
