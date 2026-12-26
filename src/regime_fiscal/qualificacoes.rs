//! Qualificações pela descrição do item usadas por mais de um regime fiscal.
//! As de um só regime ficam no arquivo da respectiva legislação.
//!
//! Um mesmo item não pode ser, ao mesmo tempo, de Alíquota Zero e de Incidência Monofásica:
//! cada qualificação tem aqui a sua única definição.

use regex::Regex;
use std::sync::OnceLock;

/// Expressão regular aplicada à descrição do item, compilada no primeiro uso.
pub(crate) struct Qualificacao {
    padrao: &'static str,
    regex: OnceLock<Regex>,
}

impl Qualificacao {
    pub(crate) const fn new(padrao: &'static str) -> Self {
        Self {
            padrao,
            regex: OnceLock::new(),
        }
    }

    /// A descrição do item satisfaz a qualificação?
    pub(crate) fn indica(&self, descricao: &str) -> bool {
        self.regex
            .get_or_init(|| Regex::new(self.padrao).expect("expressão regular válida"))
            .is_match(descricao)
    }
}

/// Água mineral natural (2201.10.00, Ex 01 e Ex 02).
pub(crate) static AGUA_MINERAL: Qualificacao = Qualificacao::new(r"(?i)\b[áa]gua\s*min(eral)?\b");

/// Águas que não são minerais naturais, ainda que assim descritas.
pub(crate) static AGUA_NAO_NATURAL: Qualificacao = Qualificacao::new(r"(?i)artificia|adicionad");

/// Inoculante agrícola (Lei nº 10.925/2004, art. 1º, VI).
pub(crate) static INOCULANTE: Qualificacao = Qualificacao::new(r"(?i)inoculante");

/// Sabão de toucador (3401.11.90 Ex 01).
pub(crate) fn descricao_indica_sabao_de_toucador(descricao: &str) -> bool {
    static SABAO: Qualificacao = Qualificacao::new(r"(?i)\b(sabonete|sab[ãa]o|sab[õo]es)\b");
    SABAO.indica(descricao) || descricao_indica_ex(descricao, 1)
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
