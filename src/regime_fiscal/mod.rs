//! Módulo responsável pela gestão e aplicação das regras tributárias brasileiras de PIS e COFINS.
//!
//! Ele centraliza as lógicas de classificação fiscal para os regimes de:
//! - Alíquota Zero (com base na Lei nº 10.925/2004, Lei nº 10.865/2004, etc.)
//! - Crédito Presumido (cadeias do agronegócio e pecuária)
//! - Incidência Monofásica (combustíveis, cosméticos, fármacos, autopeças e pneus)

pub mod aplicacao_do_regime;
pub mod legislacao_aliquota_zero;
pub mod legislacao_credito_presumido;
pub mod legislacao_incidencia_monofasica;

pub use aplicacao_do_regime::*;

use regex::Regex;
use std::sync::LazyLock;

// Qualificações pela descrição do item, comuns aos regimes: um mesmo NCM não pode ser,
// ao mesmo tempo, de Alíquota Zero e de Incidência Monofásica.

/// Declara funções que testam a descrição do item contra uma expressão regular.
macro_rules! qualificacoes {
    ($($(#[$doc:meta])* $nome:ident => $padrao:literal;)*) => {$(
        $(#[$doc])*
        pub(crate) fn $nome(descricao: &str) -> bool {
            static REGEX: LazyLock<Regex> = LazyLock::new(|| Regex::new($padrao).unwrap());
            REGEX.is_match(descricao)
        }
    )*};
}

qualificacoes! {
    /// Uso veterinário (excetuado dos fertilizantes do Capítulo 31).
    descricao_indica_uso_veterinario => r"(?i)veterin[áa]ri";
    /// Defensivo agropecuário (posição 38.08).
    descricao_indica_defensivo_agricola => r"(?i)herbicida|fungicida|inseticida|acaricida|nematicida|formicida|defensivo|agrot[óo]xico|glifosato|atrazina|mancozeb|2,4[- ]?d\b";
    /// Saneante de uso doméstico: não é defensivo agropecuário.
    descricao_indica_domissanitario => r"(?i)desinfetante|sanitizante|domissanit|dom[ée]stic|repelente|barata|mosquito";
    /// Pão comum e pré-mistura para pão comum.
    descricao_indica_pao_comum => r"(?i)p[ãa]o\s*(comum|franc[êe]s|de\s*sal)";
    /// Carne de aves.
    descricao_indica_ave => r"(?i)\b(frango|galinha|galo|aves?)\b";
    /// Ovinos e caprinos.
    descricao_indica_ovino_ou_caprino => r"(?i)\b(ovin|caprin|cordeiro|carneiro|cabrit|borrego)";
    /// Sêmens e embriões.
    descricao_indica_semen_ou_embriao => r"(?i)\bs[êe]m[ea]ns?\b|embri[ãaõo]";
    /// Bebidas frias do parágrafo único do art. 14 da Lei nº 13.097/2015.
    descricao_indica_bebida_fria => r"(?i)refrigerante|refresco|cerveja|energ[ée]tic|isot[ôo]nic|repositor|taurina|cafe[íi]na|\bch[áa]\b";
    /// Água (posição 22.01).
    descricao_indica_agua => r"(?i)\b[áa]gua";
    /// Peça própria para veículos automotores.
    descricao_indica_uso_automotivo => r"(?i)ve[íi]c|automot|autom[óo]vel|caminh|[ôo]nibus|trator|\bmotor";
    /// Peça própria para máquinas das posições 84.29 e 84.33.
    descricao_indica_maquina_pesada => r"(?i)trator|escavad|carregad|niveladora|bulldozer|colheit|ca[çc]amba";
    /// Acionamento elétrico de vidros de veículos.
    descricao_indica_vidro_eletrico => r"(?i)vidro";
}

/// Álcool/etanol (e não bebida alcoólica).
pub(crate) fn descricao_indica_etanol(descricao: &str) -> bool {
    static ETANOL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"(?i)etanol|[áa]lcool\s*(et[ií]l|anidro|hidratado|carburante|combust)|^\s*[áa]lcool\b",
        )
        .unwrap()
    });
    ETANOL.is_match(descricao)
}

/// Inoculante agrícola (Lei nº 10.925/2004, art. 1º, VI).
pub(crate) fn descricao_indica_inoculante(descricao: &str) -> bool {
    static INOCULANTE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)inoculante").unwrap());
    INOCULANTE.is_match(descricao)
}

/// Leites, bebidas e compostos lácteos.
pub(crate) fn descricao_indica_lacteo(descricao: &str) -> bool {
    static LACTEO: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\b(leite|l[áa]cte|achocolat|iogurte|yogurt|beb\w*\.?\s*l[áa]c)").unwrap()
    });
    LACTEO.is_match(descricao)
}

/// Sabão de toucador (3401.11.90 Ex 01).
pub(crate) fn descricao_indica_sabao_de_toucador(descricao: &str) -> bool {
    static SABAO: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)\b(sabonete|sab[ãa]o|sab[õo]es)\b").unwrap());
    SABAO.is_match(descricao) || descricao_indica_ex(descricao, 1)
}

/// Verifica se a descrição indica o "Ex" tarifário `numero` (ex.: "Ex 02", "EX-2", "ex.02").
///
/// Os "Ex" não fazem parte do código NCM: só podem ser inferidos pela descrição do item.
/// O "ex" deve iniciar uma palavra (evita "complex 02") e o número deve ser exatamente `numero`.
pub(crate) fn descricao_indica_ex(descricao: &str, numero: u32) -> bool {
    let minusculas: String = descricao.to_lowercase();
    let bytes = minusculas.as_bytes();
    let mut inicio_da_busca: usize = 0;

    while let Some(posicao) = minusculas[inicio_da_busca..].find("ex") {
        let posicao_do_ex = inicio_da_busca + posicao;
        let apos_o_ex = posicao_do_ex + 2;

        let inicia_palavra =
            posicao_do_ex == 0 || !bytes[posicao_do_ex - 1].is_ascii_alphanumeric();

        let digitos: String = minusculas[apos_o_ex..]
            .chars()
            .skip_while(|c| matches!(c, ' ' | '.' | '-' | '_' | ':'))
            .take_while(char::is_ascii_digit)
            .collect();

        if inicia_palavra && digitos.parse::<u32>() == Ok(numero) {
            return true;
        }

        inicio_da_busca = apos_o_ex;
    }

    false
}

#[cfg(test)]
#[path = "../tests/regime_fiscal.rs"]
mod tests_enquadramento;
