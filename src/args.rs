use crate::{ExcelMemoryMode, JoinResult};
use clap::{
    //ArgAction,
    Command,
    CommandFactory,
    Parser,
    builder::{
        Styles,
        styling::{AnsiColor, Effects},
    },
};
use serde::{Deserialize, Serialize};
use std::{default, path::PathBuf};

/// Custom Clap styling to mimic a beautiful colored help menu.
fn get_styles() -> Styles {
    let cyan = AnsiColor::Cyan.on_default();
    let green = AnsiColor::Green.on_default();
    let yellow = AnsiColor::Yellow.on_default();

    Styles::styled()
        .header(yellow | Effects::BOLD)
        .usage(yellow | Effects::BOLD)
        .literal(green)
        .placeholder(cyan)
}

/*
https://www.perrygeo.com/getting-started-with-application-configuration-in-rust.html
https://stackoverflow.com/questions/55133351/is-there-a-way-to-get-clap-to-use-default-values-from-a-file
https://rust-cli.github.io/book/in-depth/config-files.html
https://docs.rs/confy/latest/confy/index.html

How to Set Environment Variables in Linux:
export DELIMITER_FILE1='|'

How to Print Environment Variables in Linux:
printenv DELIMITER_FILE1
or
echo $DELIMITER_FILE1

Removing shell variable and values:
unset DELIMITER_FILE1
*/

/// Read command line arguments with priority order:
/// 1. command line arguments
/// 2. environment
/// 3. config file
/// 4. defaults
///
/// At the end add or update config file.
#[derive(Debug, Clone, PartialEq, Parser, Serialize, Deserialize)]
#[command( // Read from `Cargo.toml`
    author, version, about,
    long_about = None,
    next_line_help = true,
    styles=get_styles(),
)]
pub struct Arguments {
    /// The first file with CSV format.
    ///
    /// Left side in DataFrame
    #[arg(short('1'), long, required_unless_present = "exemplos")]
    pub file1: Option<PathBuf>,

    /// The second file with CSV format.
    ///
    /// Right side in DataFrame
    #[arg(short('2'), long, required_unless_present = "exemplos")]
    pub file2: Option<PathBuf>,

    /// Enter the delimiter for the first input csv file.
    ///
    /// The default delimiter is `|`
    #[arg(short('a'), long, env("DELIMITER_INPUT_1"), required = false)]
    pub delimiter_input_1: Option<char>,

    /// Enter the delimiter for the second input csv file.
    ///
    /// The default delimiter is `;`
    #[arg(short('b'), long, env("DELIMITER_INPUT_2"), required = false)]
    pub delimiter_input_2: Option<char>,

    /// Enter the delimiter for the output csv file.
    ///
    /// The default is `;`
    #[arg(short('d'), long, env("DELIMITER_OUTPUT"), required = false)]
    pub delimiter_output: Option<char>,

    /// Calculation Period: start date (format: yyyymm)
    ///
    /// Período de Apuração Inicial
    ///
    /// Exemple: 202001
    #[arg(short('s'), long, required = false)]
    pub date_start: Option<u32>,

    /// Calculation Period: final date (format: yyyymm)
    ///
    /// Período de Apuração Final
    ///
    /// Exemple: 202312
    #[arg(short('f'), long, required = false)]
    pub date_final: Option<u32>,

    /// Exclui itens de operações de SAÍDA dos arquivos finais.
    ///
    /// Ou seja, não imprimir nos arquivos finais as operações em que:
    ///
    /// Tipo de Operação = Saídas (01 <= CST <= 49)
    #[arg(short('e'), long, required = false)]
    pub excluir_saidas: Option<bool>,

    /// Seleciona o modo de consumo de memória para a geração da planilha Excel.
    ///
    /// Select the memory consumption mode for generating the Excel spreadsheet.
    #[arg(short('m'), long("memory-mode"), value_enum, verbatim_doc_comment)]
    pub memory_mode: Option<ExcelMemoryMode>, // Alterado para Option

    /// Apply filter: Retain only credit entries (50 <= CST <= 66)
    ///
    /// Reter apenas operações de crédito
    ///
    /// Ou seja, imprimir nos arquivos finais itens de operações com alguna
    ///
    /// Natureza da Base de Cálculo.
    #[arg(short('o'), long, required = false)]
    pub operacoes_de_creditos: Option<bool>,

    /// Print CSV files
    #[arg(short('c'), long, required = false)]
    pub print_csv: Option<bool>,

    /// Print XLSX (Excel) files
    #[arg(short('x'), long, required = false, default_value = "true")]
    pub print_xlsx: Option<bool>,

    /// Print PARQUET files
    #[arg(short('p'), long, required = false)]
    pub print_parquet: Option<bool>,

    /// Eliminate columns that contain only null values.
    // #[arg(short('r'), long, required = false, action=ArgAction::SetTrue)]
    #[arg(short('r'), long, required = false)]
    pub remove_null_columns: Option<bool>,

    /// Show typical and complete usage examples (dados fictícios).
    #[arg(short('X'), long, action = clap::ArgAction::SetTrue)]
    #[serde(skip)]
    pub exemplos: bool,

    /// Print additional information in the terminal
    #[arg(short('v'), long, required = false)]
    verbose: Option<bool>,
}

/// confy needs to implement the default Arguments.
impl default::Default for Arguments {
    fn default() -> Self {
        Arguments {
            file1: None,
            file2: None,
            delimiter_input_1: Some('|'),
            delimiter_input_2: Some(';'),
            delimiter_output: Some(';'),
            date_start: None,
            date_final: None,
            excluir_saidas: Some(false),
            memory_mode: Some(ExcelMemoryMode::default()), // Usa o padrão do enum automaticamente
            operacoes_de_creditos: Some(false),
            print_csv: Some(false),
            print_xlsx: Some(true),
            print_parquet: Some(false),
            remove_null_columns: Some(true),
            verbose: Some(true),
            exemplos: false,
        }
    }
}

impl Arguments {
    /// Build Arguments struct
    pub fn build() -> JoinResult<Self> {
        let app: Command = Arguments::command();
        let app_name: &str = app.get_name();
        let args: Arguments = Arguments::parse();
        if args.exemplos {
            args.print_exemplos();
            crate::quit();
        }
        let args: Arguments = args
            .get_config_file(app_name)?
            .set_config_file(app_name)?
            .print_config_file(app_name)?;
        Ok(args)
    }

    /// Imprime exemplos típicos e completos de uso (dados fictícios).
    fn print_exemplos(&self) {
        let version = env!("CARGO_PKG_VERSION");
        println!(
            r#"join_with_assignments v{version} — cruzamento EFD Contribuições x Documentos Fiscais (NF-e/CT-e)
Claudio F S Rodrigues <claudiofsrodrigues@gmail.com>

EXEMPLOS TÍPICOS E COMPLETOS DE USO (dados fictícios)

1) Cruzamento padrão (EFD à esquerda, Docs Fiscais à direita):
   join_with_assignments -1 efd.csv -2 docs.csv -c true -p true -r true -s 202401 -f 202603

2) Delimitadores de entrada/saída (-a, -b, -d):
   join_with_assignments -1 efd.csv -2 docs.csv -a '|' -b ';' -d ';' -c true

3) Filtros de operação:
   # Reter apenas operações de crédito (CST 50 a 66):
   join_with_assignments -1 efd.csv -2 docs.csv -o true -c true
   # Excluir operações de saída dos arquivos finais:
   join_with_assignments -1 efd.csv -2 docs.csv -e true -c true

4) Período de apuração (-s / -f, formato yyyymm):
   join_with_assignments -1 efd.csv -2 docs.csv -s 202401 -f 202612 -c true -p true

5) Excel e modo de memória (-m: constant | low | memory):
   join_with_assignments -1 efd.csv -2 docs.csv -m memory
   join_with_assignments -1 efd.csv -2 docs.csv -m constant

6) Saídas geradas:
   # df_itens_de_docs_fiscais_result, df_consolidacao_natureza_da_bcalc(_result)
   # em CSV/Parquet/XLSX; o XLSX traz as abas Itens, EFD (original) e EFD (após auditoria).
   join_with_assignments -1 efd.csv -2 docs.csv -c true -p true -r true -o true

7) Integração com read-xml (gerar os docs fiscais a partir dos XMLs):
   read-xml -catrb --collapse-spaces
   join_with_assignments -1 'Info do Contribuinte EFD Contribuicoes.csv' -2 'Info da Receita sobre o Contribuinte.csv' -c true -p true
"#
        );
    }

    /// Get configuration file.
    ///
    /// A new configuration file is created with default values if none exists.
    fn get_config_file(mut self, app_name: &str) -> JoinResult<Self> {
        let config_file: Arguments = confy::load(app_name, None)?;

        self.file1 = self.file1.or(config_file.file1);
        self.file2 = self.file2.or(config_file.file2);
        self.delimiter_input_1 = self.delimiter_input_1.or(config_file.delimiter_input_1);
        self.delimiter_input_2 = self.delimiter_input_2.or(config_file.delimiter_input_2);
        self.delimiter_output = self.delimiter_output.or(config_file.delimiter_output);
        self.date_start = self.date_start.or(config_file.date_start);
        self.date_final = self.date_final.or(config_file.date_final);
        self.remove_null_columns = self.remove_null_columns.or(config_file.remove_null_columns);
        self.verbose = self.verbose.or(config_file.verbose);
        self.memory_mode = self.memory_mode.or(config_file.memory_mode);

        Ok(self)
    }

    /// Save changes made to a configuration object
    fn set_config_file(self, app_name: &str) -> JoinResult<Self> {
        confy::store(app_name, None, self.clone())?;
        Ok(self)
    }

    /// Print configuration file path and its contents
    ///
    /// ~/.config/join_with_assignments/default-config.toml
    fn print_config_file(self, app_name: &str) -> JoinResult<Self> {
        if self.verbose.unwrap_or(true) {
            let file_path: PathBuf = confy::get_configuration_file_path(app_name, None)?;
            println!("Configuration file: '{}'", file_path.display());

            let toml: String = toml::to_string_pretty(&self)?;
            println!("\t{}", toml.replace('\n', "\n\t"));
        }

        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::args::Arguments;

    // cargo test -- --help
    // cargo test -- --nocapture
    // cargo test -- --show-output

    #[test]
    /// `cargo test -- --show-output teste_de_logica`
    fn teste_de_logica() -> JoinResult<()> {
        let args: Arguments = Arguments {
            file1: None,
            file2: None,
            delimiter_input_1: Some('|'),
            delimiter_input_2: Some(';'),
            delimiter_output: Some(';'),
            date_start: None,
            date_final: None,
            excluir_saidas: Some(false),
            memory_mode: None,
            operacoes_de_creditos: Some(false),
            print_csv: Some(false),
            print_xlsx: Some(true),
            print_parquet: Some(false),
            remove_null_columns: Some(true),
            verbose: Some(true),
            exemplos: false,
        };

        let config_file: Arguments = Arguments {
            //file1: None,
            file1: Some("file2".into()),
            file2: None,
            date_start: None,
            date_final: None,
            delimiter_input_1: Some('|'),
            delimiter_input_2: Some(';'),
            delimiter_output: Some(';'),
            excluir_saidas: Some(false),
            memory_mode: None,
            operacoes_de_creditos: Some(false),
            print_csv: Some(false),
            print_xlsx: Some(true),
            print_parquet: Some(false),
            remove_null_columns: Some(true),
            verbose: Some(true),
            exemplos: false,
        };

        let mut args1 = Arguments::default();
        let mut args2 = Arguments::default();

        if args1.file1.is_none() && config_file.file1.is_some() {
            args1.file1 = config_file.clone().file1;
        }

        args2.file1 = args2.file1.or(config_file.clone().file1);

        println!("args:        {args:?}");
        println!("config_file: {config_file:?}\n");
        println!("args1:       {args1:?}");
        println!("args2:       {args2:?}");

        assert_eq!(args1, args2);

        Ok(())
    }
}

#[cfg(test)]
mod tests_exemplos {
    use super::*;

    #[test]
    fn exemplos_dispensa_arquivos_obrigatorios() {
        let args = Arguments::try_parse_from(["join_with_assignments", "-X"])
            .expect("-X deve ser aceito sem arquivos");
        assert!(args.exemplos);
        assert!(args.file1.is_none());
        assert!(
            Arguments::try_parse_from(["join_with_assignments"]).is_err(),
            "sem -X, file1/file2 são obrigatórios"
        );
    }
}
