package storage.buffer;

import java.util.*;

/**
 * 顺序预读策略：检测顺序访问模式并预读后续页面
 */
public class SequentialReadAheadStrategy implements ReadAheadStrategy {
    private final Queue<String> accessHistory = new LinkedList<>();
    private final int historySize = 3;
    private final int readAheadDistance = 2;
    
    @Override
    public List<String> predictPages(String currentPageId, int maxPages) {
        List<String> predictions = new ArrayList<>();
        
        // 检测是否为顺序访问
        if (isSequentialAccess()) {
            try {
                int currentId = Integer.parseInt(currentPageId);
                for (int i = 1; i <= Math.min(maxPages, readAheadDistance); i++) {
                    predictions.add(String.valueOf(currentId + i));
                }
            } catch (NumberFormatException e) {
                // 如果页面ID不是数字，尝试其他预测方式
            }
        }
        
        return predictions;
    }
    
    @Override
    public void recordAccess(String pageId) {
        accessHistory.offer(pageId);
        if (accessHistory.size() > historySize) {
            accessHistory.poll();
        }
    }
    
    private boolean isSequentialAccess() {
        if (accessHistory.size() < 2) return false;
        
        List<String> history = new ArrayList<>(accessHistory);
        try {
            for (int i = 1; i < history.size(); i++) {
                int prev = Integer.parseInt(history.get(i - 1));
                int curr = Integer.parseInt(history.get(i));
                if (curr != prev + 1) {
                    return false;
                }
            }
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }
    
    @Override
    public String getStrategyName() {
        return "Sequential";
    }
}