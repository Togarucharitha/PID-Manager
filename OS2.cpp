#include <iostream>
#include <queue>
#include <mutex>
#include <thread>
#include <condition_variable>
#include <chrono>
#include <unordered_map>
#include <algorithm>
#include <atomic>
#include <shared_mutex>
#include <iomanip>
#include <functional>
#include <sstream>
#include <vector>

using namespace std;
using namespace chrono;

const int MIN_PID = 100;
const int MAX_PID = 5000;
const int PID_RANGE = MAX_PID - MIN_PID + 1;
const int STARVATION_THRESHOLD = 1; // seconds
const int AGING_INTERVAL = 1; // seconds for priority aging

enum Priority { HIGH = 0, MEDIUM = 1, LOW = 2 };

// Node structure for the binary tree
struct PIDNode {
    int pid;            // Actual PID value
    bool allocated;     // Allocation status (0 = free, 1 = allocated)
    int priority;       // For heap ordering (0 = HIGH, 1 = MEDIUM, 2 = LOW)
    
    PIDNode() : pid(0), allocated(false), priority(0) {}
    PIDNode(int p, bool a, int pr) : pid(p), allocated(a), priority(pr) {}
};

// Process structure for tracking process information
struct Process {
    int processID;
    Priority originalPriority;
    Priority currentPriority;
    steady_clock::time_point arrivalTime;
    int cpuBurst;
    int agingCount;

    Process() : processID(0), originalPriority(LOW), currentPriority(LOW), 
                cpuBurst(0), arrivalTime(steady_clock::now()), agingCount(0) {}

    Process(int pid, Priority p, int burst)
        : processID(pid), originalPriority(p), currentPriority(p),
          cpuBurst(burst), arrivalTime(steady_clock::now()), agingCount(0) {}

    void age() {
        agingCount++;
        if (currentPriority > HIGH && agingCount >= 2) {
            currentPriority = static_cast<Priority>(static_cast<int>(currentPriority) - 1);
            agingCount = 0;
        }
    }
};

// Binary heap implementation for PID allocation
class PIDHeap {
private:
    vector<PIDNode> heap;
    vector<int> pidToIndex;  // Maps PID to its index in the heap
    int size;
    int capacity;
    
    // Helper functions for heap operations
    int parent(int i) { return (i - 1) / 2; }
    int leftChild(int i) { return 2 * i + 1; }
    int rightChild(int i) { return 2 * i + 2; }
    
    void heapifyUp(int index) {
        if (index == 0) return;
        
        int p = parent(index);
        if (compareNodes(heap[index], heap[p])) {
            swap(heap[index], heap[p]);
            pidToIndex[heap[index].pid - MIN_PID] = index;
            pidToIndex[heap[p].pid - MIN_PID] = p;
            heapifyUp(p);
        }
    }
    
    void heapifyDown(int index) {
        int smallest = index;
        int left = leftChild(index);
        int right = rightChild(index);
        
        if (left < size && compareNodes(heap[left], heap[smallest]))
            smallest = left;
        
        if (right < size && compareNodes(heap[right], heap[smallest]))
            smallest = right;
        
        if (smallest != index) {
            swap(heap[index], heap[smallest]);
            pidToIndex[heap[index].pid - MIN_PID] = index;
            pidToIndex[heap[smallest].pid - MIN_PID] = smallest;
            heapifyDown(smallest);
        }
    }
    
    // Compare nodes: non-allocated < allocated, and then by priority level
    bool compareNodes(const PIDNode& a, const PIDNode& b) {
        if (a.allocated != b.allocated)
            return !a.allocated;  // Non-allocated comes first
        
        return a.priority < b.priority;  // Lower priority value (higher actual priority) comes first
    }
    
public:
    PIDHeap(int priorityLevel, int startPID, int count) : size(count), capacity(count) {
        heap.resize(capacity);
        pidToIndex.resize(PID_RANGE, -1);
        
        for (int i = 0; i < count; i++) {
            int pid = startPID + i;
            heap[i] = PIDNode(pid, false, priorityLevel);
            pidToIndex[pid - MIN_PID] = i;
        }
        
        // Build the heap
        for (int i = size / 2 - 1; i >= 0; i--) {
            heapifyDown(i);
        }
    }
    
    // Allocate a PID and return it, or -1 if none available
    int allocatePID() {
        if (size == 0 || heap[0].allocated)
            return -1;  // No free PIDs
        
        int pid = heap[0].pid;
        heap[0].allocated = true;
        heapifyDown(0);
        return pid;
    }
    
    // Release a PID
    bool releasePID(int pid) {
        int index = pidToIndex[pid - MIN_PID];
        if (index == -1 || !heap[index].allocated)
            return false;  // PID not found or already free
        
        heap[index].allocated = false;
        heapifyUp(index);
        return true;
    }
    
    // Check if a specific PID is available
    bool isPIDAvailable(int pid) {
        int index = pidToIndex[pid - MIN_PID];
        return (index != -1 && !heap[index].allocated);
    }
    
    // Check if any PID is available
    bool hasAvailablePID() {
        return size > 0 && !heap[0].allocated;
    }
    
    // Print the heap (for debugging)
    void printHeap() {
        cout << "Heap: ";
        for (int i = 0; i < size; i++) {
            cout << "[PID: " << heap[i].pid << ", Alloc: " << heap[i].allocated << "] ";
        }
        cout << endl;
    }
};

// Custom comparator for the process priority queue
struct ProcessCompare {
    bool operator()(const Process& a, const Process& b) {
        // First check priority (lower number = higher priority)
        if (a.currentPriority != b.currentPriority) {
            return a.currentPriority > b.currentPriority;
        }
        // If same priority, check arrival time
        return a.arrivalTime > b.arrivalTime;
    }
};

// Custom comparator for starvation queue
struct StarvationCompare {
    bool operator()(const Process& a, const Process& b) {
        auto now = steady_clock::now();
        auto aStarve = duration_cast<seconds>(now - a.arrivalTime).count();
        auto bStarve = duration_cast<seconds>(now - b.arrivalTime).count();
        return aStarve < bStarve;
    }
};

class PIDManager {
private:
    // Binary heaps for different priority levels
    PIDHeap highPriorityHeap;
    PIDHeap mediumPriorityHeap;
    PIDHeap lowPriorityHeap;
    
    priority_queue<Process, vector<Process>, ProcessCompare> readyQueue;
    priority_queue<Process, vector<Process>, StarvationCompare> starvationQueue;

    mutable shared_mutex heapMutex;
    mutex queueMutex;
    condition_variable cv;
    unordered_map<int, Process> allocatedPIDs;
    unordered_map<int, Process> starvationMap;
    atomic<bool> terminate{false};
    atomic<bool> isProcessingPID{false};

    string getFormattedTime() {
        auto now = system_clock::now();
        auto now_time = system_clock::to_time_t(now);
        stringstream ss;
        ss << put_time(localtime(&now_time), "%H:%M:%S");
        return ss.str();
    }

public:
    PIDManager() : 
        highPriorityHeap(0, MIN_PID, PID_RANGE / 3),
        mediumPriorityHeap(1, MIN_PID + PID_RANGE / 3, PID_RANGE / 3),
        lowPriorityHeap(2, MIN_PID + 2 * (PID_RANGE / 3), PID_RANGE - 2 * (PID_RANGE / 3))
    {}

    void shutdown() {
        terminate = true;
        cv.notify_all();
    }

    void requestPID(int processID, Priority priority, int burst, steady_clock::time_point arrivalTime) {
        Process p(processID, priority, burst);
        p.arrivalTime = arrivalTime;
        
        {
            lock_guard<mutex> lock(queueMutex);
            readyQueue.push(p);
            starvationMap[processID] = p;
            starvationQueue.push(p);
            
            cout << "[" << getFormattedTime() << "] Process " << processID 
                 << " (" << (priority == HIGH ? "HIGH" : priority == MEDIUM ? "MEDIUM" : "LOW") 
                 << ") requested a PID" << endl;
        }
        
        cv.notify_one();
    }

    void processAllocationLoop() {
        while (!terminate) {
            unique_lock<mutex> lock(queueMutex);
            
            // Wait for a process to arrive or the aging interval to elapse
            auto waitResult = cv.wait_for(lock, chrono::seconds(AGING_INTERVAL), [this]() {
                return terminate || !readyQueue.empty();
            });
            
            if (terminate) break;
            
            // Check for and handle starvation
            checkForStarvation();
            
            // Process the queue if processes are available
            if (!readyQueue.empty()) {
                // Always take the highest priority process (which will be at the top of the queue)
                Process nextProcess = readyQueue.top();
                readyQueue.pop();
                
                // Release the mutex while allocating PID and sleeping
                lock.unlock();
                
                isProcessingPID = true;
                allocateAndReleasePID(nextProcess);
                
                // 1-second buffer time after allocation
                this_thread::sleep_for(seconds(1));
                isProcessingPID = false;
                
                // Reacquire the lock for the next iteration
                lock.lock();
                
                // Remove from starvation tracking
                starvationMap.erase(nextProcess.processID);
                rebuildStarvationQueue();
            }
            else if (!waitResult) {
                // No processes processed, apply aging
                applyAging();
            }
        }
    }

private:
    void checkForStarvation() {
        auto now = steady_clock::now();
        vector<int> starvedProcessIDs;
        
        // Find all starved processes
        for (auto& [pid, proc] : starvationMap) {
            auto waitTime = duration_cast<seconds>(now - proc.arrivalTime).count();
            if (waitTime >= STARVATION_THRESHOLD && proc.currentPriority > HIGH) {
                starvedProcessIDs.push_back(pid);
            }
        }
        
        // Promote starved processes
        if (!starvedProcessIDs.empty()) {
            // Create a new queue with promoted processes
            priority_queue<Process, vector<Process>, ProcessCompare> newQueue;
            
            while (!readyQueue.empty()) {
                Process p = readyQueue.top();
                readyQueue.pop();
                
                // Check if this process is starved
                if (find(starvedProcessIDs.begin(), starvedProcessIDs.end(), p.processID) != starvedProcessIDs.end()) {
                    cout << "[" << getFormattedTime() << "] [Starvation] Process " << p.processID 
                         << " promoted to HIGH priority" << endl;
                    p.currentPriority = HIGH;
                    starvationMap[p.processID] = p; // Update starvation map
                }
                
                newQueue.push(p);
            }
            
            readyQueue = move(newQueue);
            rebuildStarvationQueue();
        }
    }
    
    void rebuildStarvationQueue() {
        // Rebuild starvation queue from the map
        priority_queue<Process, vector<Process>, StarvationCompare> newQueue;
        for (const auto& [pid, proc] : starvationMap) {
            newQueue.push(proc);
        }
        starvationQueue = move(newQueue);
    }

    void applyAging() {
        priority_queue<Process, vector<Process>, ProcessCompare> tempQueue;
        bool anyProcessAged = false;
        
        // Age all processes in the queue
        while (!readyQueue.empty()) {
            Process p = readyQueue.top();
            readyQueue.pop();
            
            Priority oldPriority = p.currentPriority;
            p.age();
            
            if (oldPriority != p.currentPriority) {
                cout << "[" << getFormattedTime() << "] [Aging] Process " << p.processID 
                     << " promoted from " << static_cast<int>(oldPriority) 
                     << " to " << static_cast<int>(p.currentPriority) << endl;
                anyProcessAged = true;
                
                // Update in starvation map
                starvationMap[p.processID] = p;
            }
            
            tempQueue.push(p);
        }
        
        readyQueue = move(tempQueue);
        
        if (anyProcessAged) {
            rebuildStarvationQueue();
        }
    }

    void allocateAndReleasePID(const Process& p) {
        int assignedPID = -1;
        bool success = false;

        // Try to allocate a PID from the appropriate heap based on priority
        {
            unique_lock<shared_mutex> lock(heapMutex);
            
            // First try the heap matching the process priority
            if (p.currentPriority == HIGH) {
                assignedPID = highPriorityHeap.allocatePID();
                success = (assignedPID != -1);
            } else if (p.currentPriority == MEDIUM) {
                assignedPID = mediumPriorityHeap.allocatePID();
                success = (assignedPID != -1);
            } else {
                assignedPID = lowPriorityHeap.allocatePID();
                success = (assignedPID != -1);
            }
            
            // If no PID in preferred heap, try other heaps in priority order
            if (!success) {
                if (p.currentPriority != HIGH) {
                    assignedPID = highPriorityHeap.allocatePID();
                    success = (assignedPID != -1);
                }
                
                if (!success && p.currentPriority == LOW) {
                    assignedPID = mediumPriorityHeap.allocatePID();
                    success = (assignedPID != -1);
                }
            }
            
            if (success) {
                allocatedPIDs[assignedPID] = p;
            }
        }

        if (!success) {
            cout << "[" << getFormattedTime() << "] [Failed] No PID available for process " 
                 << p.processID << endl;
            
            // Re-add to queue if allocation failed
            lock_guard<mutex> lock(queueMutex);
            readyQueue.push(p);
            return;
        }

        cout << "[" << getFormattedTime() << "] [Allocated] Process " << p.processID 
             << " with priority " << static_cast<int>(p.currentPriority)
             << " got PID " << assignedPID << endl;

        // Start a thread to simulate process execution and release the PID after burst time
        thread([=, this]() {
            this_thread::sleep_for(seconds(p.cpuBurst));
            releasePID(assignedPID);
        }).detach();
    }

    void releasePID(int pid) {
        bool success = false;
        Process releasedProcess;
        
        {
            unique_lock<shared_mutex> lock(heapMutex);
            
            // Find which heap contains this PID and release it
            if (pid >= MIN_PID && pid < MIN_PID + PID_RANGE / 3) {
                success = highPriorityHeap.releasePID(pid);
            } else if (pid >= MIN_PID + PID_RANGE / 3 && pid < MIN_PID + 2 * (PID_RANGE / 3)) {
                success = mediumPriorityHeap.releasePID(pid);
            } else if (pid >= MIN_PID + 2 * (PID_RANGE / 3) && pid <= MAX_PID) {
                success = lowPriorityHeap.releasePID(pid);
            }
            
            if (success) {
                auto it = allocatedPIDs.find(pid);
                if (it != allocatedPIDs.end()) {
                    releasedProcess = it->second;
                    allocatedPIDs.erase(it);
                }
            }
        }
        
        if (success) {
            cout << "[" << getFormattedTime() << "] [Released] PID " << pid 
                 << " from Process " << releasedProcess.processID << " is now free" << endl;
            cv.notify_one();
        }
    }
};

int main() {
    PIDManager manager;
    thread allocator([&]() { manager.processAllocationLoop(); });

    int n;
    cout << "Enter number of processes: ";
    cin >> n;

    vector<tuple<int, Priority, int, int>> processes;

    for (int i = 0; i < n; ++i) {
        int pid, burst, arrivalOffset;
        string priorityStr;
        Priority priority;

        cout << "\nProcess " << i + 1 << ":\n";
        cout << "Enter Process ID: ";
        cin >> pid;

        cout << "Enter Priority (HIGH / MEDIUM / LOW): ";
        cin >> priorityStr;

        transform(priorityStr.begin(), priorityStr.end(), priorityStr.begin(), ::toupper);

        if (priorityStr == "HIGH") priority = HIGH;
        else if (priorityStr == "MEDIUM") priority = MEDIUM;
        else priority = LOW;

        cout << "Enter CPU Burst Time (in seconds): ";
        cin >> burst;

        cout << "Enter Arrival Offset (in seconds): ";
        cin >> arrivalOffset;

        processes.emplace_back(pid, priority, burst, arrivalOffset);
    }

    auto baseTime = steady_clock::now();

    for (auto& [pid, priority, burst, arrivalOffset] : processes) {
        thread([=, &manager]() {
            this_thread::sleep_for(seconds(arrivalOffset));
            manager.requestPID(pid, priority, burst, baseTime + seconds(arrivalOffset));
        }).detach();
    }

    this_thread::sleep_for(seconds(60));  // Wait longer to handle user input cases
    manager.shutdown();
    allocator.join();

    return 0;
}