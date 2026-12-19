# Selecting applicable deletes

The planner uses file identity, sequence numbers and partitions to select the delete descriptors applicable to each data file. The execution scanner reads and applies those selected descriptors.
