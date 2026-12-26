use super::*;
use crate::configure_the_environment;

// cargo test -- --help
// cargo test -- --nocapture
// cargo test -- --show-output

#[test]
/// `cargo test -- --show-output test_analisar_situacao02`
fn test_analisar_situacao02() -> JoinResult<()> {
    configure_the_environment();

    let glosar: &str = coluna(Middle, "glosar");

    let dataframe: DataFrame = df! [
        "Linhas" => [1, 2, 3, 4, 5, 6],
        "Tipo de Operação" => [1, 2, 4, 2, 1, 1],
        "Período de Apuração" => [
            "2022-01-01", "2022-02-01", "2022-03-01",
            "2022-04-01", "2022-01-01", "2022-02-01"
        ],
        "Código de Situação Tributária (CST)" => [56, 56, 56, 56, 56, 56],
        "Natureza da Base de Cálculo dos Créditos" => [2, 2, 2, 2, 2, 2],
        "Valor da Base de Cálculo das Contribuições" => [23.6, 20.3, 140.0, 859.01, -238.41, 9852.07],
        "Glosar Base de Cálculo de PIS/PASEP e COFINS" => [
            "Situação 01 &", "", "",
            "Situação 01 &", "", ""
        ],
        "Data da Emissão do Documento Fiscal" => [None::<&str>; 6],
        "Dia da Emissão : NF Item (Todos)" => [
            "2022-01-01", "2022-02-01", "2022-03-01",
            "2011-04-01", "2022-01-01", "2022-05-02"
        ],
        "optional" => [Some(28), Some(300), None, Some(2), Some(-30), None],
    ]?;

    println!("dataframe original:\n{dataframe}\n");

    let options = StrptimeOptions {
        format: Some("%Y-%-m-%-d".into()),
        strict: false, // If set then polars will return an error if any date parsing fails
        exact: true, // If polars may parse matches that not contain the whole string e.g. “foo-2021-01-01-bar” could match “2021-01-01”
        cache: true, // use a cache of unique, converted dates to apply the datetime conversion.
    };

    let lazyframe: LazyFrame = dataframe
        .lazy()
        .with_column(col("^(Período|Data|Dia).*$").str().to_date(options));

    println!(
        "dataframe após formatar 'Dia da Emissão':\n{}\n",
        lazyframe.clone().collect()?
    );

    let args: Arguments = Arguments::default();
    println!("args: {args:#?}\n");

    let lz: LazyFrame = analisar_situacao02(lazyframe, &args)?
        .with_column(col(glosar))
        .format_values();

    let result = lz.collect()?;

    println!("result:\n{result:?}\n");

    let col: &Column = result.column(glosar)?;
    let vec_option: Vec<Option<&str>> = col.str()?.iter().collect();

    // Linhas sem Situação 02 mantêm o texto original.
    assert_eq!(&vec_option[..3], &[Some("Situação 01"), Some(""), Some("")]);
    assert_eq!(vec_option[4], Some(""));

    // Linha 4: emissão em 2011 (PA 2022) é extemporânea e está prescrita.
    let prescrita: &str = vec_option[3].unwrap_or_default();
    assert!(prescrita.starts_with("Situação 01 & Situação 02: Crédito extemporâneo."));
    assert!(prescrita.contains("Direito prescrito"));

    // Linha 6: emissão posterior à janela e dentro do prazo: extemporânea sem prescrição.
    let extemporanea: &str = vec_option[5].unwrap_or_default();
    assert!(extemporanea.starts_with("Situação 02: Crédito extemporâneo."));
    assert!(!extemporanea.contains("Direito prescrito"));

    Ok(())
}

#[test]
/// `cargo test -- --show-output test_analisar_situacao10`
fn test_analisar_situacao10() -> JoinResult<()> {
    configure_the_environment();

    let top: &str = coluna(Left, "tipo_operacao");
    let natureza: &str = coluna(Left, "natureza");
    let cst: &str = coluna(Left, "cst");
    let origem_do_item: &str = coluna(Right, "origem"); // "Registro de Origem do Item : NF Item (Todos)"
    let descricao_cfop: &str = coluna(Right, "descricao_cfop"); // "Descrição CFOP : NF Item (Todos)"
    let valor_bc: &str = coluna(Left, "valor_bc"); // "Valor da Base de Cálculo das Contribuições";
    let glosar: &str = coluna(Middle, "glosar");

    let dataframe: DataFrame = df! [
        top            => [1, 1, 1, 1, 1, 1],
        natureza       => [1, 2, 3, 4, 5, 6],
        cst            => [50, 51, 52, 53, 60, 56],
        origem_do_item => ["CTe", "cte", "CTE", "CTe", "CTE", "CTe"],
        descricao_cfop => ["Anula", "Amostra", "Venda sem brinde", "Anula", "anulação", "Anula da Compra"],
        "optional"     => [Some(28), Some(300), None, Some(2), Some(-30), None],
        valor_bc       => [23.6, 0.3, 10.0, 89.01, -3.41, 52.07],
        glosar         => ["Situação 01 &", "", "Situação 03 &", "", "", "Situação 02 &"],
    ]?;

    println!("dataframe: {dataframe}\n");

    let lazyframe: LazyFrame = dataframe.lazy();

    let lf_itens_de_docs_fiscais_result: LazyFrame = analisar_situacao10(lazyframe)?;

    let df_itens_de_docs_fiscais_result: DataFrame = lf_itens_de_docs_fiscais_result.collect()?;

    println!("df_itens_de_docs_fiscais_result: {df_itens_de_docs_fiscais_result}\n");

    // Get columns from dataframe
    let bcal_values: &Column = df_itens_de_docs_fiscais_result.column(valor_bc)?;

    // Get columns with into_iter()
    let vec_opt_bcal_values: Vec<Option<f64>> = bcal_values.f64()?.iter().collect();

    println!("vec_opt_bcal_values: {vec_opt_bcal_values:?}\n");

    // Get columns from dataframe
    let glosar: &Column = df_itens_de_docs_fiscais_result.column(glosar)?;
    let glosar_values: Vec<Option<&str>> = glosar.str()?.iter().collect();
    println!("glosar_values: {glosar_values:#?}\n");

    assert_eq!(
        vec_opt_bcal_values,
        vec![
            Some(0.0),
            Some(0.0),
            Some(10.0),
            Some(0.0),
            Some(0.0),
            Some(52.07)
        ]
    );

    Ok(())
}

#[test]
/// cargo test -- --show-output identificar_elementos_em_uma_lista
fn identificar_elementos_em_uma_lista() -> PolarsResult<()> {
    let regime_tributario: &str = coluna(Right, "regime_tributario"); // "CRT : NF (Todos)"

    // 1. Construir o DataFrame inicial
    let df = df! {
        // coluna "CRT" com valores de 1 a 4
        regime_tributario => [Some(1), Some(2), Some(3), Some(4), None],
        "Letras" => ["a", "b", "c", "d", "e"]
    }?;

    println!("df: {}", df);

    let simples_nacional = "eh_simples_nacional";

    // 2. Usar o Lazy API para adicionar a coluna condicional
    let df_resultado = df
        .lazy() // Entra no modo Lazy para melhor performance e sintaxe
        .with_column(
            optante_do_simples_nacional_ou_mei()?.alias(simples_nacional), // Adiciona a coluna com um nome amigável
        )
        .collect()?; // Executa as operações e volta para um DataFrame comum

    // 3. Imprimir o resultado
    println!("df_resultado: {}", df_resultado);

    let col_condicao: Vec<bool> = df_resultado
        .column(simples_nacional)?
        .bool()?
        .iter()
        .flatten()
        .collect();

    println!("col_condicao: {:?}", col_condicao);
    assert_eq!(col_condicao, [true, false, false, true, false]);

    Ok(())
}
