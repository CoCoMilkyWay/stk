#include "disk/Sweep.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "gui/Gui.hpp"

int main() {
  disk::sweep();
  FeatureRead::sweep_stale();
  return GUI::RunGUI();
}
