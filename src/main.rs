use chrono::{DateTime, Local};
use claudiofsr_lib::clear_terminal_screen;
use execution_time::ExecutionTime;
use join_with_assignments::*;
use polars::prelude::*;

/*
Comandos úteis durante o desenvolvimento:

    cargo fmt && cargo clippy --all-targets && cargo test
    cargo test -- --show-output
    cargo doc --open
    cargo run -- -X
    cargo install --path .

Inspeção dos arquivos gerados com o Boring Data Tool (bdt):
<https://github.com/andygrove/bdt>

    bdt schema df_itens_de_docs_fiscais_result.parquet
    bdt count --table df_itens_de_docs_fiscais_result.parquet
*/

fn main() {
    if let Err(erro) = executar() {
        eprintln!("A operação falhou!\n{erro}");
        std::process::exit(1);
    }
}

/// Fluxo principal: leitura, pareamento, apuração, glosas e gravação.
fn executar() -> JoinResult<()> {
    // Antes de limpar a tela: --help e --exemplos apenas imprimem e encerram.
    let args: Arguments = Arguments::ler();

    clear_terminal_screen();
    configure_the_environment();
    show_sysinfo()?;

    let args: Arguments = args.completar()?;
    let cronometro = ExecutionTime::start();

    let df_itens: DataFrame = get_dataframe_after_assignments(&args)?;

    let df_consolidacao: DataFrame = obter_consolidacao_nat(&df_itens, false)?;

    let df_itens_auditados: DataFrame = glosar_bc(&df_itens, &args)?;

    let df_consolidacao_auditada: DataFrame = obter_consolidacao_nat(&df_itens_auditados, true)?;

    // Reúne a base de cálculo declarada e a auditada no mesmo DataFrame.
    let df_unificado: DataFrame = integrate_and_sort_column(df_itens, df_itens_auditados)?;

    let df_filtrado: DataFrame = apply_filter(df_unificado, &args)?;

    let df_itens_final: DataFrame = conditionally_remove_null_columns(df_filtrado, &args)?;

    let saidas: [(&str, DataFrame); 3] = [
        ("df_itens_de_docs_fiscais_result", df_itens_final),
        ("df_consolidacao_natureza_da_bcalc", df_consolidacao),
        (
            "df_consolidacao_natureza_da_bcalc_result",
            df_consolidacao_auditada,
        ),
    ];

    gravar_saidas(saidas, &args)?;

    let agora: DateTime<Local> = Local::now();
    println!("Data: {}", agora.format("%d/%m/%Y"));
    println!(
        "Tempo total de execução: {}\n",
        cronometro.get_elapsed_time()
    );

    Ok(())
}

/// Grava os DataFrames nos formatos solicitados.
fn gravar_saidas(saidas: [(&str, DataFrame); 3], args: &Arguments) -> JoinResult<()> {
    let (nomes, dataframes): (Vec<&str>, Vec<DataFrame>) = saidas
        .into_iter()
        .map(|(nome, mut df)| {
            df.rechunk_mut(); // exigido pelo PolarsXlsxWriter
            (nome, df)
        })
        .unzip();

    if args.print_parquet {
        for (nome, df) in nomes.iter().zip(&dataframes) {
            write_pqt(df, nome)?;
        }
    }

    if args.print_csv {
        let delimitador: char = args.delimiter_output.unwrap_or(';');
        for (nome, df) in nomes.iter().zip(&dataframes) {
            write_csv(df, nome, delimitador)?;
        }
    }

    if !args.no_xlsx {
        write_xlsx(&dataframes, args.memory_mode)?;
    }

    Ok(())
}
