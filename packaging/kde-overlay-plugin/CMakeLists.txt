cmake_minimum_required(VERSION 3.16)

project(syncbear-dolphin-overlay VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_AUTOMOC ON)

# Qt 6.12 needs this before KF6 pulls in the Qml macros.
set(QT_DEFAULT_MAJOR_VERSION 6)
# A plugin must be a shared object, and the KCoreAddons macro needs this path.
set(BUILD_SHARED_LIBS ON)
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)

find_package(ECM REQUIRED NO_MODULE)
set(CMAKE_MODULE_PATH ${ECM_MODULE_PATH} ${CMAKE_MODULE_PATH})
include(KDEInstallDirs)
# Qt reads its plugins from <libdir>/qt6/plugins. Keep "lib", not the Debian
# triplet, so the package files stay in one known place.
set(KDE_INSTALL_PLUGINDIR "lib/qt6/plugins" CACHE PATH "Qt plugin folder" FORCE)

find_package(Qt6 6.5 REQUIRED COMPONENTS Core Network)
find_package(KF6 6.0 REQUIRED COMPONENTS CoreAddons KIO)

# The plugin lands in <plugindir>/kf6/overlayicon, where Dolphin looks for it.
kcoreaddons_add_plugin(syncbearoverlayplugin
    INSTALL_NAMESPACE "kf6/overlayicon"
    SOURCES syncbearoverlayplugin.cpp
)
target_link_libraries(syncbearoverlayplugin PRIVATE Qt6::Core Qt6::Network KF6::KIOCore)

install(FILES
    icons/emblem-syncbear-synced.svg
    icons/emblem-syncbear-pending.svg
    icons/emblem-syncbear-syncing.svg
    icons/emblem-syncbear-conflict.svg
    icons/emblem-syncbear-error.svg
    icons/emblem-syncbear-ignored.svg
    DESTINATION ${KDE_INSTALL_ICONDIR}/hicolor/scalable/emblems
)

# Small helper that loads the plugin and prints its answer. Used by the tests.
add_executable(overlay-probe probe/overlay_probe.cpp)
target_link_libraries(overlay-probe PRIVATE Qt6::Core Qt6::Gui KF6::CoreAddons KF6::KIOCore)
