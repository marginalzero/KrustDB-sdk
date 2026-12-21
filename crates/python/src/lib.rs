use arrow_array::RecordBatch;
use arrow_pyarrow::PyArrowType;
use krustdb_client::{Error, Session, Value};
use pyo3::{
    create_exception,
    exceptions::{PyConnectionError, PyRuntimeError, PyValueError},
    prelude::*,
    types::PyBytes,
};
use std::{
    net::{Shutdown, TcpStream, ToSocketAddrs},
    sync::Mutex,
    time::Duration,
};

create_exception!(_native, QError, PyRuntimeError);
create_exception!(_native, UnknownOutcome, PyConnectionError);
fn error(e: Error) -> PyErr {
    match e {
        Error::Q(bytes) => {
            Python::with_gil(|py| QError::new_err((PyBytes::new(py, &bytes).unbind(),)))
        }
        Error::Unknown => {
            UnknownOutcome::new_err("request interrupted; check server state before retrying")
        }
        Error::Malformed | Error::Limit | Error::Unsupported(_) | Error::Configuration => {
            PyValueError::new_err(format!("{e:?}"))
        }
        _ => PyConnectionError::new_err(format!("{e:?}")),
    }
}
#[pyclass(frozen)]
struct Wire {
    session: Mutex<Session>,
    socket: TcpStream,
    #[pyo3(get)]
    capability: u8,
}
#[pymethods]
impl Wire {
    #[new]
    fn new(
        py: Python<'_>,
        host: String,
        port: u16,
        timeout: f64,
        tls: bool,
        identity: Vec<u8>,
    ) -> PyResult<Self> {
        let duration = Duration::try_from_secs_f64(timeout)
            .map_err(|_| PyValueError::new_err("invalid timeout"))?;
        if duration.is_zero() || duration.as_secs() > 86400 {
            return Err(PyValueError::new_err("timeout outside (0, 86400]"));
        }
        let s = py
            .allow_threads(|| {
                if tls {
                    Session::secure(&host, port, duration, &identity)
                } else {
                    let addr = if host == "localhost" {
                        ([127, 0, 0, 1], port).into()
                    } else {
                        (host.as_str(), port)
                            .to_socket_addrs()?
                            .find(|a| a.ip().is_loopback())
                            .ok_or(Error::Configuration)?
                    };
                    Session::local(addr, duration, &identity)
                }
            })
            .map_err(error)?;
        Ok(Self {
            socket: s.interrupt().map_err(error)?,
            capability: s.capability(),
            session: Mutex::new(s),
        })
    }
    fn close(&self) {
        let _ = self.socket.shutdown(Shutdown::Both);
        if let Ok(mut s) = self.session.try_lock() {
            let _ = s.close();
        }
    }
    fn send<'py>(
        &self,
        py: Python<'py>,
        body: &[u8],
        typed: bool,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let result = py
            .allow_threads(|| {
                let mut s = self.session.try_lock().map_err(|_| Error::Admission)?;
                if typed {
                    s.request(&Value::decode(body)?)
                } else {
                    s.execute(body)
                }
            })
            .map_err(error)?;
        Ok(PyBytes::new(py, &result.encode()))
    }
}

#[pyfunction]
fn call<'py>(py: Python<'py>, name: &[u8], args: Vec<Vec<u8>>) -> PyResult<Bound<'py, PyBytes>> {
    let values = args
        .iter()
        .map(|b| Value::decode(b))
        .collect::<Result<Vec<_>, _>>()
        .map_err(error)?;
    let v = Value::call(name, &values).map_err(error)?;
    Ok(PyBytes::new(py, &v.encode()))
}
#[pyfunction]
fn batch(raw: &[u8], exact: bool) -> PyResult<PyArrowType<RecordBatch>> {
    krustdb_arrow::to_batch(&Value::decode(raw).map_err(error)?, exact)
        .map(PyArrowType)
        .map_err(PyValueError::new_err)
}
#[pyfunction]
fn encode<'py>(
    py: Python<'py>,
    batch: PyArrowType<RecordBatch>,
    raw: &[u8],
    exact: bool,
) -> PyResult<Bound<'py, PyBytes>> {
    let v = krustdb_arrow::from_batch(&batch.0, &Value::decode(raw).map_err(error)?, exact)
        .map_err(PyValueError::new_err)?;
    Ok(PyBytes::new(py, &v.encode()))
}
#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Wire>()?;
    m.add("QError", m.py().get_type::<QError>())?;
    m.add("UnknownOutcome", m.py().get_type::<UnknownOutcome>())?;
    m.add_function(wrap_pyfunction!(call, m)?)?;
    m.add_function(wrap_pyfunction!(batch, m)?)?;
    m.add_function(wrap_pyfunction!(encode, m)?)?;
    Ok(())
}
