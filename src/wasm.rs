use anyhow::Result;
#[cfg(feature = "wasm")]
use wasmtime::*;
use serde_json::Value;

#[cfg(feature = "wasm")]
pub struct WasmTransformer {
    engine: Engine,
    module: Module,
}

#[cfg(not(feature = "wasm"))]
#[derive(Debug, Clone)]
pub struct WasmTransformer;

#[cfg(feature = "wasm")]
impl WasmTransformer {
    pub fn new(path: &str) -> Result<Self> {
        let engine = Engine::default();
        let module = Module::from_file(&engine, path)?;
        Ok(Self { engine, module })
    }

    pub fn transform(&self, payload: &Value) -> Result<Value> {
        let mut store = Store::new(&self.engine, ());
        let instance = Instance::new(&mut store, &self.module, &[])?;
        
        let transform = instance.get_typed_func::<(i32, i32), (i32)>(&mut store, "transform")?;
        
        let input_str = serde_json::to_string(payload)?;
        
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| anyhow::anyhow!("wasm module must export memory"))?;
        
        let input_ptr = 0;
        memory.write(&mut store, input_ptr, input_str.as_bytes())?;
        
        let output_ptr = transform.call(&mut store, (input_ptr as i32, input_str.len() as i32))?;
        if output_ptr <= 4 {
            return Err(anyhow::anyhow!("invalid output pointer from wasm transform"));
        }
        
        let mut output_len_buf = [0u8; 4];
        memory.read(&store, (output_ptr - 4) as usize, &mut output_len_buf)?;
        let output_len = i32::from_le_bytes(output_len_buf) as usize;
        
        let mut output_buf = vec![0u8; output_len];
        memory.read(&store, output_ptr as usize, &mut output_buf)?;
        
        let output_str = String::from_utf8(output_buf)?;
        let transformed_payload: Value = serde_json::from_str(&output_str)?;
        
        Ok(transformed_payload)
    }
}

#[cfg(not(feature = "wasm"))]
impl WasmTransformer {
    pub fn new(_path: &str) -> Result<Self> {
        Err(anyhow::anyhow!(
            "WASM support is disabled. Enable the `wasm` feature."
        ))
    }

    pub fn transform(&self, _payload: &Value) -> Result<Value> {
        Err(anyhow::anyhow!(
            "WASM support is disabled. Enable the `wasm` feature."
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transform_reports_error_for_missing_module() {
        let err = WasmTransformer::new("./does-not-exist.wasm");
        assert!(err.is_err());
    }
}
