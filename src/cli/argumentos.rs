use super::preferencias::Preferencias;
use crate::{ExcelMemoryMode, JoinResult};
use clap::{
    CommandFactory, Parser,
    builder::{
        Styles,
        styling::{AnsiColor, Effects},
    },
    error::ErrorKind,
};
use serde::Serialize;
use std::path::PathBuf;

const ENTRADA: &str = "Arquivos de entrada";
const PERIODO: &str = "Período de Apuração";
const FILTROS: &str = "Filtros da aba de itens";
const SAIDAS: &str = "Arquivos de saída";
const GERAL: &str = "Geral";

/// Cores do menu de ajuda.
fn estilos() -> Styles {
    let ciano = AnsiColor::Cyan.on_default();
    let verde = AnsiColor::Green.on_default();
    let amarelo = AnsiColor::Yellow.on_default();

    Styles::styled()
        .header(amarelo | Effects::BOLD)
        .usage(amarelo | Effects::BOLD)
        .literal(verde)
        .placeholder(ciano)
}

/// Converte o delimitador informado em um único caractere ASCII.
///
/// Aceita `tab` ou `\t` para a tabulação.
fn ler_delimitador(texto: &str) -> Result<char, String> {
    let mut caracteres = texto.chars();

    match (texto, caracteres.next(), caracteres.next()) {
        ("tab" | r"\t", ..) => Ok('\t'),
        (_, Some(c), None) if c.is_ascii() => Ok(c),
        _ => Err("use um único caractere ASCII (ex.: '|', ';') ou 'tab'".into()),
    }
}

/// Converte um Período de Apuração no formato `aaaamm`.
fn ler_periodo(texto: &str) -> Result<u32, String> {
    let invalido = || "use o formato aaaamm, com mês de 01 a 12 (ex.: 202401)".to_string();

    if texto.len() != 6 || !texto.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalido());
    }

    let periodo: u32 = texto.parse().map_err(|_| invalido())?;

    if (1..=12).contains(&(periodo % 100)) {
        Ok(periodo)
    } else {
        Err(invalido())
    }
}

/// Argumentos da linha de comando.
///
/// Prioridade: linha de comando, variáveis de ambiente, arquivo de configuração
/// (somente preferências) e valores padrão.
#[derive(Debug, Clone, Default, PartialEq, Parser, Serialize)]
#[command(
    author,
    version,
    about = "Pareia a EFD Contribuições com os Documentos Fiscais e aponta glosas de créditos",
    long_about = None,
    after_help = "Exemplos de uso: join-with-assignments -X",
    next_line_help = true,
    styles = estilos(),
)]
pub struct Arguments {
    /// Arquivo CSV da EFD Contribuições (lado esquerdo).
    #[arg(
        short('1'),
        long,
        value_name = "EFD.csv",
        required_unless_present = "exemplos",
        help_heading = ENTRADA
    )]
    pub file1: Option<PathBuf>,

    /// Arquivo CSV dos Documentos Fiscais, NF-e/CT-e (lado direito).
    #[arg(
        short('2'),
        long,
        value_name = "DOCS.csv",
        required_unless_present = "exemplos",
        help_heading = ENTRADA
    )]
    pub file2: Option<PathBuf>,

    /// Delimitador do arquivo da EFD [padrão: |].
    #[arg(
        short('a'),
        long,
        env("DELIMITER_INPUT_1"),
        value_parser = ler_delimitador,
        help_heading = ENTRADA
    )]
    pub delimiter_input_1: Option<char>,

    /// Delimitador do arquivo dos Documentos Fiscais [padrão: ;].
    #[arg(
        short('b'),
        long,
        env("DELIMITER_INPUT_2"),
        value_parser = ler_delimitador,
        help_heading = ENTRADA
    )]
    pub delimiter_input_2: Option<char>,

    /// Delimitador dos arquivos CSV gerados [padrão: ;].
    #[arg(
        short('d'),
        long,
        env("DELIMITER_OUTPUT"),
        value_parser = ler_delimitador,
        help_heading = SAIDAS
    )]
    pub delimiter_output: Option<char>,

    /// Período de Apuração inicial (aaaamm), usado na análise do crédito extemporâneo.
    ///
    /// Se omitido, vale o primeiro período encontrado na EFD.
    #[arg(short('s'), long, value_name = "AAAAMM", value_parser = ler_periodo, help_heading = PERIODO)]
    pub date_start: Option<u32>,

    /// Período de Apuração final (aaaamm), usado na análise do crédito extemporâneo.
    ///
    /// Se omitido, vale o último período encontrado na EFD.
    #[arg(short('f'), long, value_name = "AAAAMM", value_parser = ler_periodo, help_heading = PERIODO)]
    pub date_final: Option<u32>,

    /// Não exibe na aba de itens as operações de saída (CST 01 a 49).
    #[arg(short('e'), long, help_heading = FILTROS)]
    pub excluir_saidas: bool,

    /// Exibe na aba de itens somente as entradas com crédito (CST 50 a 66).
    ///
    /// Prevalece sobre --excluir-saidas.
    #[arg(short('o'), long, help_heading = FILTROS)]
    pub operacoes_de_creditos: bool,

    /// Mantém as colunas que contêm apenas valores nulos.
    #[arg(short('k'), long, help_heading = FILTROS)]
    pub keep_null_columns: bool,

    /// Gera os arquivos CSV.
    #[arg(short('c'), long, help_heading = SAIDAS)]
    pub print_csv: bool,

    /// Não gera a planilha Excel (XLSX), produzida por padrão.
    #[arg(short('x'), long, help_heading = SAIDAS)]
    pub no_xlsx: bool,

    /// Gera os arquivos Parquet.
    #[arg(short('p'), long, help_heading = SAIDAS)]
    pub print_parquet: bool,

    /// Uso de memória na geração da planilha Excel [padrão: low].
    #[arg(short('m'), long, value_enum, help_heading = SAIDAS)]
    pub memory_mode: Option<ExcelMemoryMode>,

    /// Exibe exemplos de uso (dados fictícios) e encerra.
    #[arg(short('X'), long, help_heading = GERAL)]
    #[serde(skip)]
    pub exemplos: bool,

    /// Não exibe o arquivo de configuração nem os argumentos em uso.
    #[arg(short('q'), long, help_heading = GERAL)]
    #[serde(skip)]
    pub quiet: bool,
}

impl Arguments {
    /// Interpreta a linha de comando.
    ///
    /// Encerra o programa após `--help`, `--version`, `--exemplos` ou argumento inválido.
    pub fn ler() -> Self {
        let args: Arguments = Arguments::parse();

        if args.exemplos {
            super::exemplos::imprimir_exemplos();
            crate::quit();
        }

        if let Err(motivo) = args.validar_periodo() {
            Arguments::command()
                .error(ErrorKind::ValueValidation, motivo)
                .exit();
        }

        args
    }

    /// Completa os argumentos com as preferências salvas e grava o arquivo de configuração.
    pub fn completar(self) -> JoinResult<Self> {
        let comando = Arguments::command();
        let nome: &str = comando.get_name();

        let salvas: Preferencias = confy::load(nome, None)?;
        let (args, preferencias) = self.aplicar_preferencias(salvas);

        confy::store(nome, None, &preferencias)?;
        args.exibir_configuracao(nome)?;

        Ok(args)
    }

    /// O Período de Apuração inicial não pode ser posterior ao final.
    fn validar_periodo(&self) -> Result<(), String> {
        match (self.date_start, self.date_final) {
            (Some(inicio), Some(fim)) if inicio > fim => Err(format!(
                "o período inicial ({inicio}) é posterior ao período final ({fim})"
            )),
            _ => Ok(()),
        }
    }

    /// Usa as preferências salvas no que foi omitido e devolve as que devem ser gravadas.
    ///
    /// Somente delimitadores e modo de memória são preferências. Arquivos, período e
    /// opções pertencem a cada execução: uma auditoria não pode contaminar a seguinte.
    fn aplicar_preferencias(mut self, salvas: Preferencias) -> (Self, Preferencias) {
        let preferencias = Preferencias {
            delimiter_input_1: self.delimiter_input_1.unwrap_or(salvas.delimiter_input_1),
            delimiter_input_2: self.delimiter_input_2.unwrap_or(salvas.delimiter_input_2),
            delimiter_output: self.delimiter_output.unwrap_or(salvas.delimiter_output),
            memory_mode: self.memory_mode.unwrap_or(salvas.memory_mode),
        };

        self.delimiter_input_1 = Some(preferencias.delimiter_input_1);
        self.delimiter_input_2 = Some(preferencias.delimiter_input_2);
        self.delimiter_output = Some(preferencias.delimiter_output);
        self.memory_mode = Some(preferencias.memory_mode);

        (self, preferencias)
    }

    /// Exibe o caminho do arquivo de configuração e os argumentos em uso.
    ///
    /// Exemplo: `~/.config/join-with-assignments/default-config.toml`
    fn exibir_configuracao(&self, nome: &str) -> JoinResult<()> {
        if !self.quiet {
            let caminho: PathBuf = confy::get_configuration_file_path(nome, None)?;
            println!("Arquivo de configuração: '{}'", caminho.display());

            let toml: String = toml::to_string_pretty(self)?;
            println!("\t{}", toml.replace('\n', "\n\t"));
        }

        Ok(())
    }
}

#[cfg(test)]
#[path = "../tests/cli/argumentos.rs"]
mod tests_argumentos;
