# A plugin that cannot be loaded must not keep the others from loading

raise RuntimeError("this plugin is broken")
