use crate::{Side::Left, coluna, cst_50_a_66, receita_nao_nula};
use polars::prelude::*;

// ============================================================================
// ENUMS DE DOMÍNIO
// ============================================================================

/// Colunas que sofrem o processo de rateio proporcional de créditos comuns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Coluna {
    Trib,
    NTrib,
    Export,
    RBNCum,
    RBCum,
    RBTotal,
}

impl Coluna {
    /// Retorna o nome físico da coluna na tabela de dados.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Trib => "RBNC_Tributada",
            Self::NTrib => "RBNC_NTributada",
            Self::Export => "RBNC_Exportação",
            Self::RBNCum => "RecBrutaNCumulativa",
            Self::RBCum => "RecBrutaCumulativa",
            Self::RBTotal => "ReceitaBrutaTotal",
        }
    }
}

// ============================================================================
// ESTRUTURA PRINCIPAL
// ============================================================================

/// Estrutura para processar o rateio proporcional de créditos comuns e exclusivos.
pub struct RateioDosCreditos {
    /// Dígito final do CST (`cst % 10`), utilizado como identificador mútuo exclusivo.
    cst_digito: Expr,
    /// Fator de proporcionalidade não cumulativo (RBNC / Total).
    fator_rbnc: Expr,
    /// Fator de proporcionalidade cumulativo (RBC / Total).
    fator_rbc: Expr,
    /// Base de Cálculo original das contribuições.
    valor_bc: Expr,
}

impl Default for RateioDosCreditos {
    fn default() -> Self {
        Self::new()
    }
}

impl RateioDosCreditos {
    /// Inicializa as expressões básicas do rateador.
    pub fn new() -> Self {
        let cst_digito = col(coluna(Left, "cst")) % lit(10);
        let valor_bc = col(coluna(Left, "valor_bc"));

        let fator_rbnc = col(Coluna::RBNCum.as_str()) / col(Coluna::RBTotal.as_str());
        let fator_rbc = col(Coluna::RBCum.as_str()) / col(Coluna::RBTotal.as_str());

        Self {
            cst_digito,
            fator_rbnc,
            fator_rbc,
            valor_bc,
        }
    }

    // =========================================================================
    // Lógica Matemática e Métodos Auxiliares
    // =========================================================================

    /// Verifica se o dígito final do CST é igual ao valor fornecido.
    #[inline]
    fn cst_eq(&self, valor: i64) -> Expr {
        self.cst_digito.clone().eq(lit(valor))
    }

    /// Verifica se o dígito final do CST é menor que o valor fornecido.
    #[inline]
    fn cst_lt(&self, valor: i64) -> Expr {
        self.cst_digito.clone().lt(lit(valor))
    }

    /// Rateio proporcional entre duas receitas do subgrupo do CST.
    #[inline]
    fn ratear_parcial(&self, col_dest: Coluna, col_outro: Coluna) -> Expr {
        let denominador = col(col_dest.as_str()) + col(col_outro.as_str());

        // Evita divisão por zero retornando 0.0 se a soma das receitas do subgrupo for nula
        let proporcao = when(denominador.clone().gt(lit(0.0)))
            .then(col(col_dest.as_str()) / denominador)
            .otherwise(lit(0.0));

        self.valor_bc.clone() * self.fator_rbnc.clone() * proporcao
    }

    /// Rateio global (CSTs de dígito final 6: CSTs 56 e 66).
    #[inline]
    fn ratear_global(&self, col_dest: Coluna) -> Expr {
        let denominador = col(Coluna::RBTotal.as_str());

        // Evita divisão por zero retornando 0.0 se a receita total for nula
        when(denominador.clone().gt(lit(0.0)))
            .then(self.valor_bc.clone() * col(col_dest.as_str()) / denominador)
            .otherwise(lit(0.0))
    }

    // =========================================================================
    // Gerador Unificado de Expressões (Ponto de Entrada Único do Rust)
    // =========================================================================

    fn ratear_coluna(&self, col_tipo: Coluna) -> Expr {
        let bc = self.valor_bc.clone();

        match col_tipo {
            Coluna::Trib => when(self.cst_eq(0)) // Se CST 50 ou 60
                .then(bc) // Crédito vinculado exclusivamente a receita tributada, alocação direta.
                .when(self.cst_eq(3)) // Se CST 53 ou 63
                .then(self.ratear_parcial(Coluna::Trib, Coluna::NTrib)) // Ratear Crédito entre Receita BNC Tributada e Não Tributada
                .when(self.cst_eq(4)) // Se CST 54 ou 64
                .then(self.ratear_parcial(Coluna::Trib, Coluna::Export)) // Ratear Crédito entre Receita BNC Tributada e Exportação
                .when(self.cst_eq(6)) // Se CST 56 ou 66
                .then(self.ratear_global(Coluna::Trib)) // Ratear Crédito entre as 3 colunas de Receita BNC
                .otherwise(lit(NULL)),

            Coluna::NTrib => when(self.cst_eq(1)) // Se CST 51 ou 61
                .then(bc) // Crédito vinculado exclusivamente a receita não tributada, alocação direta.
                .when(self.cst_eq(3)) // Se CST 53 ou 63
                .then(self.ratear_parcial(Coluna::NTrib, Coluna::Trib)) // Ratear Crédito entre Receita BNC Não Tributada e Tributada
                .when(self.cst_eq(5)) // Se CST 55 ou 65
                .then(self.ratear_parcial(Coluna::NTrib, Coluna::Export)) // Ratear Crédito entre Receita BNC Não Tributada e Exportação
                .when(self.cst_eq(6)) // Se CST 56 ou 66
                .then(self.ratear_global(Coluna::NTrib)) // Ratear Crédito entre as 3 colunas de Receita BNC
                .otherwise(lit(NULL)),

            Coluna::Export => when(self.cst_eq(2)) // Se CST 52 ou 62
                .then(bc) // Crédito vinculado exclusivamente a exportação, alocação direta.
                .when(self.cst_eq(4)) // Se CST 54 ou 64
                .then(self.ratear_parcial(Coluna::Export, Coluna::Trib)) // Ratear Crédito entre Receita BNC Exportação e Tributada
                .when(self.cst_eq(5)) // Se CST 55 ou 65
                .then(self.ratear_parcial(Coluna::Export, Coluna::NTrib)) // Ratear Crédito entre Receita BNC Exportação e Não Tributada
                .when(self.cst_eq(6)) // Se CST 56 ou 66
                .then(self.ratear_global(Coluna::Export)) // Ratear Crédito entre as 3 colunas de Receita BNC
                .otherwise(lit(NULL)),

            Coluna::RBNCum => {
                when(self.cst_lt(3)) // Se CST de apropriação direta (50 a 52 ou 60 a 62)
                    .then(bc.clone()) // Alocação direta integral na Receita Bruta Não Cumulativa.
                    .otherwise(bc * self.fator_rbnc.clone())
            } // Se CST de rateio (53 a 56 ou 63 a 66), aplicar proporcionalidade da Receita Não Cumulativa.

            Coluna::RBCum => {
                when(self.cst_lt(3)) // Se CST de apropriação direta (50 a 52 ou 60 a 62)
                    .then(lit(NULL)) // Não há destinação de crédito para o regime cumulativo.
                    .otherwise(bc * self.fator_rbc.clone())
            } // Se CST de rateio (53 a 56 ou 63 a 66), aplicar proporcionalidade da Receita Cumulativa.

            Coluna::RBTotal => bc, // Alocação integral do valor da Base de Cálculo na Receita Bruta Total.
        }
    }

    // =========================================================================
    // Orquestração de Projeção com Envelopamento Único de Segurança
    // =========================================================================

    /// Consolida as expressões aplicando a verificação de segurança de forma centralizada.
    pub fn gerar_colunas_rateio(&self) -> PolarsResult<[Expr; 6]> {
        let condicao = cst_50_a_66()?.and(receita_nao_nula());

        let ratear_creditos = |col_tipo: Coluna| {
            let nome_coluna = col_tipo.as_str();
            when(condicao.clone())
                .then(self.ratear_coluna(col_tipo))
                .otherwise(col(nome_coluna))
                .alias(nome_coluna)
        };

        Ok([
            ratear_creditos(Coluna::Trib),
            ratear_creditos(Coluna::NTrib),
            ratear_creditos(Coluna::Export),
            ratear_creditos(Coluna::RBNCum),
            ratear_creditos(Coluna::RBCum),
            ratear_creditos(Coluna::RBTotal),
        ])
    }
}

// cargo test -- --help
// cargo test -- --nocapture
// cargo test -- --show-output

/// Execute os testes com:
/// cargo test -- --show-output tests_ratear_creditos
#[cfg(test)]
#[path = "../tests/apuracao/ratear_creditos.rs"]
mod tests_ratear_creditos;
