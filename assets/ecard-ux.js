
(function () {
  function sync() {
    var back = document.querySelector('.site-header .nav-back-pill');
    var path = document.querySelector('.ecard-path a');
    if (back && path) {
      path.href = back.href;
      var label = back.textContent.replace(/^\s*[‹«←]\s*/, '').trim().replace(/^回/,'');
      path.textContent = '電子名片 / ' + (label || '工具');
    }
  }
  sync();
  var back = document.querySelector('.site-header .nav-back-pill');
  if (back) new MutationObserver(sync).observe(back,{attributes:true,attributeFilter:['href'],childList:true,subtree:true,characterData:true});
  // A real status is updated only by the page's existing data lifecycle.
  window.ecardDataState = function (state, message) {
    var el=document.getElementById('ecardDataStatus');
    if (!el) return;
    el.hidden=false; el.dataset.state=state; el.textContent=message;
  };
  // Existing tablists: move focus/activate using the existing click handlers.
  // No keyboard behavior is added to non-tab controls such as radio groups.
  document.addEventListener('keydown',function(e) {
    var tab=e.target.closest && e.target.closest('[role=tab]');
    if (!tab || !['ArrowLeft','ArrowRight','Home','End'].includes(e.key)) return;
    var list=tab.closest('[role=tablist]'); if (!list) return;
    var tabs=Array.from(list.querySelectorAll('[role=tab]')).filter(function(b){return !b.disabled && b.offsetWidth>0;});
    var i=tabs.indexOf(tab); if (i<0) return;
    e.preventDefault();
    var n=e.key==='Home'?0:e.key==='End'?tabs.length-1:(i+(e.key==='ArrowRight'?1:-1)+tabs.length)%tabs.length;
    var target=tabs[n]; target.focus(); target.click();
    // Pages that rebuild chips replace the focused node.
    if (!target.isConnected) {
      var after=Array.from(list.querySelectorAll('[role=tab]')).filter(function(b){return !b.disabled && b.offsetWidth>0;});
      if (after[n]) after[n].focus();
    }
  });
  // Focusable horizontal tables preserve keyboard and touch scrolling, with their existing content.
  function scrollRegions(){
    document.querySelectorAll('.table-scroll-container,.table-scroll,.tbl-wrap,.ltv-scroll').forEach(function(el){
      if(el.scrollWidth>el.clientWidth+2 && el.clientWidth>0){
        if(!el.hasAttribute('tabindex')) el.tabIndex=0;
        if(!el.hasAttribute('aria-label')) el.setAttribute('aria-label','表格橫向捲動區');
      }
    });
  }
  window.addEventListener('resize',scrollRegions,{passive:true});
  document.addEventListener('DOMContentLoaded',scrollRegions);
  document.addEventListener('click',function(){requestAnimationFrame(scrollRegions);});
  scrollRegions();
  var pending=false;
  var regionRoot=document.body;
  if(regionRoot) new MutationObserver(function(){
    if(pending)return; pending=true;
    requestAnimationFrame(function(){pending=false;scrollRegions();});
  }).observe(regionRoot,{childList:true,subtree:true});
})();
