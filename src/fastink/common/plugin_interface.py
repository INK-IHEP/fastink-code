"""
Unified plugin interface for FastINK.

Plugins are pip-installable packages that can add custom routers and hooks.
"""

from abc import ABC, abstractmethod
from typing import Optional
from fastapi import FastAPI

from fastink.common.logger import logger


class FastINKPlugin(ABC):
    """
    Abstract base class for FastINK plugins.

    To create a plugin:
    1. Inherit from this class
    2. Implement get_name() and get_version()
    3. Override register_routers() to add custom API endpoints
    4. Override register_hooks() to replace hookable functions
    """

    @abstractmethod
    def get_name(self) -> str:
        """Return the plugin name."""
        pass

    @abstractmethod
    def get_version(self) -> str:
        """Return the plugin version."""
        pass

    def register_routers(self, app: FastAPI) -> None:
        """
        Register custom routers with the FastAPI application.

        Example:
            from fastapi import APIRouter
            router = APIRouter()

            @router.get("/hello")
            def hello():
                return {"msg": "Hello"}

            app.include_router(router, prefix="/api/v2/myplugin")
        """
        pass

    def register_hooks(self) -> None:
        """
        Register custom hook functions.

        Use register_hook() to override hookable functions in fastink.

        Example:
            from fastink.common.hooks import register_hook

            def my_custom_permission_check(username: str, permission: str) -> bool:
                # Custom logic here
                return True

            register_hook("fastink.auth.permission.check_user_permission")(my_custom_permission_check)
        """
        pass

    def initialize(self) -> None:
        """
        Perform initialization tasks.

        Called after plugin is loaded, before routers and hooks are registered.
        """
        pass

    def get_authz_scope_declarations(self) -> list[dict]:
        """Return immutable authorization declarations without initialization."""
        return []


class PluginManager:
    """Manages loading and registration of plugins."""

    def __init__(self):
        self.loaded_plugins: list[FastINKPlugin] = []
        self.configured_plugin_packages: list[str] = []
        self.active_plugin_packages: set[str] = set()
        self.failed_plugin_packages: dict[str, str] = {}

    def load_plugin_from_package(self, package_name: str) -> Optional[FastINKPlugin]:
        """
        Load a plugin from an installed package.

        The package should have a Plugin class that inherits from FastINKPlugin.
        """
        import importlib
        import sys
        import os

        try:
            # Try to import the package
            plugin_module = importlib.import_module(package_name)
        except ImportError:
            # Try path-based import for development
            plugin_base_path = '/ink/fastink-plugins'
            if os.path.exists(plugin_base_path) and plugin_base_path not in sys.path:
                sys.path.insert(0, plugin_base_path)

            try:
                plugin_module = importlib.import_module(package_name)
            except ImportError as e:
                logger.error(f"Failed to import plugin '{package_name}': {e}")
                return None

        # Look for a Plugin class
        plugin_class = getattr(plugin_module, 'Plugin', None)
        if plugin_class and isinstance(plugin_class, type) and issubclass(plugin_class, FastINKPlugin):
            try:
                return plugin_class()
            except Exception as e:
                logger.error(f"Failed to instantiate Plugin class from '{package_name}': {e}")
                return None

        # Fallback: look for any class that inherits from FastINKPlugin
        for attr_name in dir(plugin_module):
            attr = getattr(plugin_module, attr_name)
            if (isinstance(attr, type) and
                issubclass(attr, FastINKPlugin) and
                attr is not FastINKPlugin):
                try:
                    return attr()
                except Exception:
                    continue

        logger.error(f"No valid Plugin class found in '{package_name}'")
        return None

    def load_plugins_from_config(self, config_section: str = "unified_plugins") -> None:
        """Load plugins based on configuration."""
        from fastink.common.config import get_config
        from fastink.auth.scope_registry import clear_scope_definitions_cache

        clear_scope_definitions_cache()
        plugin_packages_str = get_config(config_section, "packages", "")
        self.loaded_plugins.clear()
        self.configured_plugin_packages = []
        self.active_plugin_packages.clear()
        self.failed_plugin_packages.clear()

        if not plugin_packages_str:
            logger.info("No plugins configured")
            return

        plugin_packages = [name.strip() for name in plugin_packages_str.split(",") if name.strip()]
        self.configured_plugin_packages = plugin_packages

        for package_name in plugin_packages:
            logger.info(f"Loading plugin: {package_name}")

            plugin = self.load_plugin_from_package(package_name)
            if plugin:
                try:
                    plugin.initialize()
                    self.loaded_plugins.append(plugin)
                    self.active_plugin_packages.add(package_name)
                    logger.info(f"Loaded plugin: {plugin.get_name()} v{plugin.get_version()}")
                except Exception as e:
                    self.failed_plugin_packages[package_name] = str(e)
                    logger.error(f"Failed to initialize plugin '{package_name}': {e}")
            else:
                self.failed_plugin_packages[package_name] = "Plugin could not be loaded"
                logger.error(f"Failed to load plugin: {package_name}")

    def discover_authz_scope_declarations(
        self, config_section: str = "unified_plugins"
    ) -> list:
        """Read scope declarations from configured source packages without activation."""
        import importlib
        from importlib.metadata import entry_points

        from fastink.common.config import get_config

        configured = get_config(config_section, "packages", fallback="") or ""
        packages = [name.strip() for name in configured.split(",") if name.strip()]
        candidates = []

        def plugin_class_from_module(module):
            plugin_class = getattr(module, "Plugin", None)
            if isinstance(plugin_class, type) and issubclass(plugin_class, FastINKPlugin):
                return plugin_class
            return next(
                (
                    candidate for candidate in vars(module).values()
                    if isinstance(candidate, type)
                    and candidate is not FastINKPlugin
                    and issubclass(candidate, FastINKPlugin)
                ),
                None,
            )

        def scope_provider(plugin_class):
            for method_name in (
                "get_authz_scope_declarations",
                "get_scope_definitions",
            ):
                for base in plugin_class.__mro__:
                    if base is FastINKPlugin:
                        continue
                    method = base.__dict__.get(method_name)
                    if method is not None:
                        return method_name
            return None

        for package_name in packages:
            try:
                plugin_class = plugin_class_from_module(
                    importlib.import_module(package_name)
                )
            except ImportError:
                plugin_class = None
            if plugin_class is not None:
                candidates.append((
                    package_name,
                    plugin_class,
                    self.failed_plugin_packages.get(package_name)
                    or (
                        "Plugin is not active"
                        if package_name not in self.active_plugin_packages
                        else None
                    ),
                ))

        try:
            available = entry_points()
            plugins_entry_points = (
                available.select(group="fastink.plugins")
                if hasattr(available, "select")
                else available.get("fastink.plugins", [])
            )
        except Exception:
            plugins_entry_points = []

        loaded_classes = {type(plugin) for plugin in self.loaded_plugins}
        seen_classes = {candidate[1] for candidate in candidates}
        for entry_point in plugins_entry_points:
            try:
                loaded = entry_point.load()
                if isinstance(loaded, type) and issubclass(loaded, FastINKPlugin):
                    plugin_class = loaded
                else:
                    plugin_class = plugin_class_from_module(loaded)
            except (ImportError, AttributeError):
                continue
            if plugin_class is None or plugin_class in seen_classes:
                continue
            seen_classes.add(plugin_class)
            package_name = entry_point.name
            candidates.append((
                package_name,
                plugin_class,
                self.failed_plugin_packages.get(package_name)
                or (
                    "Plugin is not configured"
                    if package_name not in packages
                    and plugin_class not in loaded_classes
                    and package_name not in self.active_plugin_packages
                    else None
                ),
            ))

        for plugin in self.loaded_plugins:
            plugin_class = type(plugin)
            if plugin_class in seen_classes:
                continue
            seen_classes.add(plugin_class)
            candidates.append((
                f"{plugin_class.__module__}:{plugin_class.__qualname__}",
                plugin_class,
                None,
            ))

        declarations = []
        for package_name, plugin_class, activation_failure in candidates:
            # Bypass __init__: declarations are trusted source, not activation.
            plugin = object.__new__(plugin_class)
            method_name = scope_provider(plugin_class)
            if method_name is None:
                continue
            values = getattr(plugin, method_name)()
            if not isinstance(values, (list, tuple)):
                raise TypeError(
                    f"{package_name} scope declarations must be a list or tuple"
                )
            declarations.extend((value, activation_failure) for value in values)
        return declarations

    def register_plugin_routers(self, app: FastAPI) -> None:
        """Register all plugin routers.

        After all plugins have added their routes, duplicate API routes
        (same path + overlapping HTTP methods) are deduplicated so that
        the LAST registration wins — matching the conflict semantics of
        hooks and computing apps (load order = priority, override is
        logged). Without this, Starlette matches routes in registration
        order, so an earlier (e.g. built-in) route would silently shadow
        a plugin route that was meant to replace it.
        """

        for plugin in self.loaded_plugins:
            try:
                plugin.register_routers(app)
                logger.info(f"Registered routers for: {plugin.get_name()}")
            except Exception as e:
                logger.error(f"Failed to register routers for '{plugin.get_name()}': {e}")

        # First pass: resolve conflicts among built-in + plugin routes
        # known at this point. main.py runs a second pass after its
        # directly-decorated routes (/health, /version, ...) are added,
        # because those register AFTER plugin routers. Idempotent.
        self.dedup_routes_last_wins(app)

    @staticmethod
    def _collect_effective_routes(container, prefix: str = "") -> list:
        """Yield (route, owning_list, effective_path) in registration order."""
        from fastapi.routing import APIRoute

        found = []
        for route in list(container):
            if isinstance(route, APIRoute):
                found.append((route, container, prefix + route.path))
                continue
            inner = getattr(route, "original_router", None)
            if inner is not None and hasattr(inner, "routes"):
                # Older flat FastAPI has no wrapper; route.path already includes
                # the mount prefix. A lazy wrapper must expose one explicitly.
                context = getattr(route, "include_context", None)
                nested_prefix = getattr(context, "prefix", None)
                if not isinstance(nested_prefix, str):
                    logger.warning(
                        "Route dedup: cannot resolve mount prefix for %r; "
                        "skipping its routes",
                        route,
                    )
                    continue
                found.extend(
                    PluginManager._collect_effective_routes(
                        inner.routes, prefix + nested_prefix
                    )
                )
        return found

    @staticmethod
    def dedup_routes_last_wins(app: FastAPI) -> None:
        """Drop earlier duplicates of (path, method) pairs, keeping the last.

        Only APIRoute entries are considered (mounts/websockets untouched).
        Every removal is logged as a warning with both endpoints so route
        overrides are visible in production logs.

        Handles both routing layouts:
        - classic FastAPI: APIRoute objects sit directly in app.routes;
        - newer FastAPI (>= 0.13x _IncludedRouter): include_router() adds
          a lazy wrapper and the APIRoutes stay inside the wrapped
          router's own .routes list. We walk wrappers recursively and
          remove shadowed routes from whichever container owns them.
        """
        entries = PluginManager._collect_effective_routes(app.routes)

        seen: dict = {}
        # route -> set of methods that are shadowed by a later registration
        shadowed_methods: dict = {}
        # Walk in reverse so the LAST registered route claims each key.
        for route, owner, effective_path in reversed(entries):
            for method in sorted(route.methods or []):
                key = (effective_path, method)
                winner = seen.get(key)
                if winner is None:
                    seen[key] = route
                elif winner is not route:
                    logger.warning(
                        "Route override: %s %s from %s.%s is shadowed; "
                        "%s.%s wins (last registration wins)",
                        method, effective_path,
                        route.endpoint.__module__, route.endpoint.__name__,
                        winner.endpoint.__module__, winner.endpoint.__name__,
                    )
                    shadowed_methods.setdefault(id(route), (route, owner, set()))[2].add(method)

        for route, owner, methods in shadowed_methods.values():
            remaining = set(route.methods or []) - methods
            if remaining:
                # Partial overlap: only subtract the conflicting methods so
                # the route keeps serving its non-shadowed methods
                # (e.g. a GET+POST route loses only its GET to a later
                # GET-only registration).
                route.methods = remaining
                # Recompute the OpenAPI operationId: it was derived from the
                # original method set at construction time and would
                # otherwise advertise a removed method.
                from fastapi.datastructures import DefaultPlaceholder

                generator = getattr(route, "generate_unique_id_function", None)
                if route.operation_id is None and generator is not None:
                    if isinstance(generator, DefaultPlaceholder):
                        fn = generator.value
                    else:
                        fn = generator
                    try:
                        route.unique_id = fn(route)
                    except Exception as exc:  # pragma: no cover - defensive
                        logger.warning(
                            "Route dedup: failed to regenerate operationId "
                            "for %s after method subtraction: %s",
                            route.path, exc,
                        )
                continue
            try:
                owner.remove(route)
            except ValueError:
                logger.error(
                    "Route dedup: could not remove shadowed route %s", route.path
                )

    def register_plugin_hooks(self) -> None:
        """Register all plugin hooks."""

        for plugin in self.loaded_plugins:
            try:
                plugin.register_hooks()
                logger.info(f"Registered hooks for: {plugin.get_name()}")
            except Exception as e:
                logger.error(f"Failed to register hooks for '{plugin.get_name()}': {e}")


# Global plugin manager instance
plugin_manager = PluginManager()
