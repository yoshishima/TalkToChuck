from importlib import import_module as _import_module

from . import debug

from .version import version as __version__

LOG_REDACTOR = debug.LogRedactor()

_LAZY_MODULES = ('auth', 'client', 'orders', 'streaming', 'utils')
__all__ = [*_LAZY_MODULES, 'debug', 'version', 'LOG_REDACTOR']


def __getattr__(name):
    if name in _LAZY_MODULES:
        return _import_module('.' + name, __name__)
    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')


def __dir__():
    return sorted(set(globals()) | set(_LAZY_MODULES))
