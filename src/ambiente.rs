use crate::JoinResult;
use std::env;
use sysinfo::System;

// https://pola-rs.github.io/polars/sysinfo/index.html
pub fn show_sysinfo() -> JoinResult<()> {
    // Usamos "new_all" para garantir que todas as listas de componentes,
    // interfaces de rede, discos e usuários já venham preenchidas.

    let mut sys = System::new_all()?;

    // Primeiro atualizamos todas as informações da struct `System`.
    sys.refresh_all();

    // Exibe as informações do sistema.

    if let Ok(sys_name) = System::name() {
        println!("System name:           {sys_name}");
    }

    if let Ok(sys_kerv) = System::kernel_version() {
        println!("System kernel version: {sys_kerv}");
    }

    if let Ok(sys_osve) = System::os_version() {
        println!("System OS version:     {sys_osve}");
    }

    // Memória RAM e swap
    // 1 byte = 8 bits
    let sys_used_memory: u64 = sys.used_memory() / (1024 * 1024);
    let sys_total_memory: u64 = sys.total_memory() / (1024 * 1024);

    println!("Memory used/total: {sys_used_memory:>8}/{sys_total_memory} Mbytes");

    // Número de CPUs
    println!("Number of CPUs: {:>9}\n", sys.cpus().len());

    Ok(())
}

/// Configura o Polars por variáveis de ambiente.
pub fn configure_the_environment() {
    // https://stackoverflow.com/questions/70830241/rust-polars-how-to-show-all-columns/75675569#75675569
    // https://pola-rs.github.io/polars/polars/index.html#config-with-env-vars
    unsafe {
        env::set_var("POLARS_FMT_TABLE_ROUNDED_CORNERS", "1"); // cantos arredondados nas tabelas UTF8
        env::set_var("POLARS_FMT_MAX_COLS", "10"); // número máximo de colunas exibidas
        env::set_var("POLARS_FMT_MAX_ROWS", "10"); // número máximo de linhas exibidas
        env::set_var("POLARS_FMT_STR_LEN", "52"); // número máximo de caracteres por valor de texto
    }
}

pub fn quit() {
    std::process::exit(0);
}
