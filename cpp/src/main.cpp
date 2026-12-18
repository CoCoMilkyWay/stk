#include "disk/Sweep.hpp"
#include "features/store/FeatureRead.hpp"
#include "gui/shell/Gui.hpp"

int main() {
  disk::sweep();
  FeatureRead::sweep_stale();
  return shell::RunGUI();
}
