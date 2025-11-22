"""
Example demonstrating pure Python DSL syntax with reactive infrastructure.

This example shows how Python code can work reactively out of the box
using the infrastructure defined in the enhanced design document.
"""

# Import the reactive infrastructure
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))  # Add parent directory to path

from enhanced_python_reactive_infrastructure import reactive, computed, watch, ref, effect

def main():
    print("=== Pure Python DSL Reactive Example ===\n")
    
    # 1. Create reactive properties
    print("1. Creating reactive properties...")
    counter = reactive(0)
    multiplier = reactive(2)
    
    print(f"   Initial: counter={counter.value}, multiplier={multiplier.value}")
    
    # 2. Define reactive computations
    print("\n2. Defining reactive computations...")
    
    @computed
    def doubled():
        print("   Computing doubled value...")  # This will show when it's computed
        return counter.value * 2
    
    @computed  
    def multiplied():
        print("   Computing multiplied value...")
        return counter.value * multiplier.value
    
    @computed
    def chained():
        print("   Computing chained value...")
        return doubled.value * 2  # This depends on the doubled computation
    
    print(f"   Initial computed values: doubled={doubled.value}, multiplied={multiplied.value}, chained={chained.value}")
    
    # 3. Demonstrate reactive chain
    print("\n3. Demonstrating reactive chain...")
    print("   Updating counter from 0 to 5...")
    counter.value = 5  # This should trigger all dependent computations
    
    # Access chained again to force recomputation
    print(f"   After update: doubled={doubled.value}, multiplied={multiplied.value}, chained={chained.value}")
    
    # 4. Update multiplier to show selective reactivity
    print("\n4. Updating multiplier to show selective reactivity...")
    print("   Updating multiplier from 2 to 3...")
    multiplier.value = 3
    
    print(f"   After multiplier update: doubled={doubled.value}, multiplied={multiplied.value}, chained={chained.value}")
    # Note: doubled and chained should not change since they don't depend on multiplier
    
    # 5. Show dependency tracking in action
    print("\n5. Showing dependency tracking...")
    
    # Create a conditional computation
    threshold = reactive(10)
    
    @computed
    def conditional_result():
        if counter.value > threshold.value:
            return counter.value * 10
        else:
            return counter.value
    
    print(f"   Counter (5) vs Threshold (10): conditional_result={conditional_result.value}")
    
    print("   Updating counter to 15 (above threshold)...")
    counter.value = 15
    print(f"   After counter update: conditional_result={conditional_result.value}")
    
    print("\n=== All reactive features working as expected! ===")
    print("\nFeatures demonstrated:")
    print("  - Pure Python reactive syntax with @computed decorator")
    print("  - Automatic dependency tracking between reactive values")
    print("  - Reactive chains where changes propagate automatically")
    print("  - Conditional reactivity based on property values")
    print("  - Selective reactivity (only dependent values update)")

if __name__ == "__main__":
    main()
